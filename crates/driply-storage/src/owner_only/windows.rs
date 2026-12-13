//! The Windows half of owner-only files: Win32 security calls.
//!
//! This module and `lmdb_backend.rs` are the only places in Driply that use `unsafe`
//! (the rest of driply-storage denies it, every other crate forbids it). Each block
//! below is a direct call into a documented Win32 function; the SAFETY comments say
//! which pointers are passed and why they are valid. Memory that Windows allocates
//! (`LocalAlloc`) is released by [`Local`], handles by [`Handle`], so an early
//! return cannot leak either.

#![allow(unsafe_code)]

use std::ffi::{c_void, OsStr};
use std::fs::File;
use std::io;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{FromRawHandle, RawHandle};
use std::path::Path;
use std::ptr::{addr_of, null_mut};
use windows_sys::Win32::Foundation::{
    CloseHandle, LocalFree, GENERIC_READ, GENERIC_WRITE, HANDLE, INVALID_HANDLE_VALUE,
};
use windows_sys::Win32::Security::Authorization::{
    ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW, GetNamedSecurityInfoW,
    SDDL_REVISION_1, SE_FILE_OBJECT,
};
use windows_sys::Win32::Security::{
    AclSizeInformation, GetAce, GetAclInformation, GetSecurityDescriptorControl, GetTokenInformation, TokenUser,
    ACCESS_ALLOWED_ACE, ACE_HEADER, ACL, ACL_SIZE_INFORMATION, DACL_SECURITY_INFORMATION, PSID, SECURITY_ATTRIBUTES,
    SE_DACL_PROTECTED, TOKEN_QUERY, TOKEN_USER,
};
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, CREATE_NEW, FILE_ATTRIBUTE_NORMAL, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
};
use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

/// The SID of the operating system itself (`NT AUTHORITY\SYSTEM`).
pub const SYSTEM_SID: &str = "S-1-5-18";
/// `ACE_HEADER::AceType` of an access-allowed and an access-denied ACE.
pub const ACCESS_ALLOWED: u8 = 0;
pub const ACCESS_DENIED: u8 = 1;

/// Memory returned by a Win32 function that must be released with `LocalFree`.
struct Local(*mut c_void);

impl Drop for Local {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: the pointer came from a Win32 function documented to allocate with
            // LocalAlloc, and it is freed exactly once, here.
            unsafe { LocalFree(self.0) };
        }
    }
}

struct Handle(HANDLE);

impl Drop for Handle {
    fn drop(&mut self) {
        // SAFETY: an open handle owned by this value, closed exactly once.
        unsafe { CloseHandle(self.0) };
    }
}

/// `s` as a NUL-terminated UTF-16 string; interior NULs are refused.
fn wide(s: &OsStr) -> io::Result<Vec<u16>> {
    let mut w: Vec<u16> = s.encode_wide().collect();
    if w.contains(&0) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "path contains a NUL character"));
    }
    w.push(0);
    Ok(w)
}

/// A string Windows allocated (`ConvertSidToStringSidW`), copied out and freed.
fn sid_string(sid: PSID) -> io::Result<String> {
    let mut out: *mut u16 = null_mut();
    // SAFETY: `sid` points to a valid SID (callers take it from a token or an ACE that
    // Windows returned); `out` receives a LocalAlloc'd string, freed by `Local`.
    if unsafe { ConvertSidToStringSidW(sid, &mut out) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let guard = Local(out.cast());
    let mut len = 0;
    // SAFETY: the string Windows returned is NUL-terminated; read up to the NUL.
    while unsafe { *out.add(len) } != 0 {
        len += 1;
    }
    // SAFETY: `len` u16s before the NUL are initialized and stay alive until `guard` drops.
    let text = String::from_utf16_lossy(unsafe { std::slice::from_raw_parts(out, len) });
    drop(guard);
    Ok(text)
}

/// The SID of the user this process runs as, e.g. `S-1-5-21-…-1001`.
pub fn current_user_sid() -> io::Result<String> {
    let mut token: HANDLE = null_mut();
    // SAFETY: GetCurrentProcess returns a pseudo-handle that needs no closing; `token`
    // receives a real handle, closed by `Handle`.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let token = Handle(token);
    let mut len = 0u32;
    // SAFETY: a size query: no buffer, Windows only writes `len`. It "fails" with
    // ERROR_INSUFFICIENT_BUFFER by design.
    unsafe { GetTokenInformation(token.0, TokenUser, null_mut(), 0, &mut len) };
    if len == 0 {
        return Err(io::Error::last_os_error());
    }
    // u64 elements keep the buffer aligned for TOKEN_USER (which holds a pointer).
    let mut buf = vec![0u64; (len as usize).div_ceil(8)];
    // SAFETY: `buf` has at least `len` writable bytes.
    if unsafe { GetTokenInformation(token.0, TokenUser, buf.as_mut_ptr().cast(), len, &mut len) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: on success the buffer starts with a TOKEN_USER whose SID points into the
    // same buffer, which is alive for the call below.
    let sid = unsafe { (*buf.as_ptr().cast::<TOKEN_USER>()).User.Sid };
    sid_string(sid)
}

/// `CreateFileW(CREATE_NEW)` with the given security descriptor, as a `File`.
fn create_with(path: &Path, descriptor: *mut c_void) -> io::Result<File> {
    let name = wide(path.as_os_str())?;
    let attributes = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor,
        bInheritHandle: 0,
    };
    // SAFETY: `name` is NUL-terminated; `attributes` and the descriptor it points to are
    // alive for the call. Access and sharing match what `std::fs::OpenOptions` uses for
    // read + write, so engines that reopen the file see nothing unusual.
    let handle = unsafe {
        CreateFileW(
            name.as_ptr(),
            GENERIC_READ | GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            &attributes,
            CREATE_NEW,
            FILE_ATTRIBUTE_NORMAL,
            null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error()); // ERROR_FILE_EXISTS is io::ErrorKind::AlreadyExists
    }
    // SAFETY: a valid file handle that nothing else owns; the File takes ownership.
    Ok(unsafe { File::from_raw_handle(handle as RawHandle) })
}

/// Create a new file whose DACL is protected (nothing inherited from the folder) and
/// grants full control to the current user and to SYSTEM only. The descriptor is part
/// of the create call, so the file never exists with any other access.
pub fn create_new_owner_only(path: &Path) -> io::Result<File> {
    let user = current_user_sid()?;
    // D: DACL, P: protected (no inheritance), A;;FA;;;X: allow FILE_ALL_ACCESS to X.
    let sddl = wide(OsStr::new(&format!("D:P(A;;FA;;;{user})(A;;FA;;;SY)")))?;
    let mut descriptor: *mut c_void = null_mut();
    // SAFETY: `sddl` is NUL-terminated; `descriptor` receives a LocalAlloc'd
    // self-relative security descriptor, freed by `Local` after the create.
    let ok = unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            null_mut(),
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    let descriptor = Local(descriptor);
    create_with(path, descriptor.0)
}

/// Create a new file whose DACL is a copy of `template`'s (protection flag included).
/// Used for engine sidecar files, so that they get the main database file's access,
/// as SQLite and LMDB already arrange on Unix.
pub fn create_new_like(path: &Path, template: &Path) -> io::Result<File> {
    let descriptor = read_descriptor(template)?;
    create_with(path, descriptor.0)
}

/// The security descriptor of `path`, DACL part only, and a pointer to that DACL
/// (null for a NULL DACL, which grants everyone everything).
fn read_descriptor_and_dacl(path: &Path) -> io::Result<(Local, *mut ACL)> {
    let name = wide(path.as_os_str())?;
    let mut dacl: *mut ACL = null_mut();
    let mut descriptor: *mut c_void = null_mut();
    // SAFETY: `name` is NUL-terminated; the owner, group and SACL outputs are not
    // requested (null). `descriptor` is LocalAlloc'd and owns the memory `dacl` points into.
    let status = unsafe {
        GetNamedSecurityInfoW(
            name.as_ptr(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION,
            null_mut(),
            null_mut(),
            &mut dacl,
            null_mut(),
            &mut descriptor,
        )
    };
    if status != 0 {
        return Err(io::Error::from_raw_os_error(status as i32));
    }
    Ok((Local(descriptor), dacl))
}

fn read_descriptor(path: &Path) -> io::Result<Local> {
    read_descriptor_and_dacl(path).map(|(descriptor, _)| descriptor)
}

/// One entry of a DACL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ace {
    /// `ACCESS_ALLOWED`, `ACCESS_DENIED`, or another ACE type (then `sid` is empty).
    pub ace_type: u8,
    pub flags: u8,
    pub mask: u32,
    pub sid: String,
}

/// What a file's DACL says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dacl {
    /// False for a NULL DACL: no restriction at all.
    pub present: bool,
    /// Whether inheritance from the parent folder is blocked.
    pub protected: bool,
    pub aces: Vec<Ace>,
}

/// Read back the DACL of `path` (for tests and diagnostics).
pub fn read_dacl(path: &Path) -> io::Result<Dacl> {
    let (descriptor, dacl) = read_descriptor_and_dacl(path)?;
    let mut control = 0u16;
    let mut revision = 0u32;
    // SAFETY: `descriptor` is the valid descriptor returned above.
    if unsafe { GetSecurityDescriptorControl(descriptor.0, &mut control, &mut revision) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let protected = control & SE_DACL_PROTECTED != 0;
    if dacl.is_null() {
        return Ok(Dacl { present: false, protected, aces: Vec::new() });
    }
    let mut info = ACL_SIZE_INFORMATION { AceCount: 0, AclBytesInUse: 0, AclBytesFree: 0 };
    // SAFETY: `dacl` points into `descriptor`, alive here; `info` is the struct this
    // information class fills, with its exact size.
    let ok = unsafe {
        GetAclInformation(
            dacl,
            (&mut info as *mut ACL_SIZE_INFORMATION).cast(),
            size_of::<ACL_SIZE_INFORMATION>() as u32,
            AclSizeInformation,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    let mut aces = Vec::with_capacity(info.AceCount as usize);
    for i in 0..info.AceCount {
        let mut ace: *mut c_void = null_mut();
        // SAFETY: `i` is below the ACE count Windows reported for this ACL.
        if unsafe { GetAce(dacl, i, &mut ace) } == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: every ACE starts with an ACE_HEADER.
        let header = unsafe { *ace.cast::<ACE_HEADER>() };
        let (mask, sid) = if header.AceType == ACCESS_ALLOWED || header.AceType == ACCESS_DENIED {
            // SAFETY: allowed and denied ACEs share the ACCESS_ALLOWED_ACE layout: the
            // mask, then the SID starting at `SidStart`, inside the ACL's memory.
            let allowed = ace.cast::<ACCESS_ALLOWED_ACE>();
            let mask = unsafe { (*allowed).Mask };
            let sid = unsafe { addr_of!((*allowed).SidStart) } as PSID;
            (mask, sid_string(sid)?)
        } else {
            (0, String::new())
        };
        aces.push(Ace { ace_type: header.AceType, flags: header.AceFlags, mask, sid });
    }
    drop(descriptor);
    Ok(Dacl { present: true, protected, aces })
}
