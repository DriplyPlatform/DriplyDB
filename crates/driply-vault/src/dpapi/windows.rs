//! The two Windows DPAPI calls a DPAPI key file needs: `CryptProtectData` and
//! `CryptUnprotectData`, current-user scope.
//!
//! This module is the only place in driply-vault that uses `unsafe` (the crate root denies it).
//! No maintained, safe Rust wrapper for user-scope DPAPI was found (December 2026): the crates on
//! crates.io are small single-author projects, and `windows-dpapi` only offers machine scope.
//! So this calls Microsoft's `windows-sys` bindings directly, the way
//! `driply-storage/src/owner_only/windows.rs` does. Each `unsafe` block is one documented Win32
//! call or the release of memory Windows allocated; the SAFETY comments say why the pointers
//! passed are valid. Memory Windows returns is wiped (when it holds the key) and released by
//! [`Local`], so an early return cannot leak it.

#![allow(unsafe_code)]

use std::ffi::c_void;
use std::io;
use std::ptr::{null, null_mut};
use windows_sys::Win32::Foundation::LocalFree;
use windows_sys::Win32::Security::Cryptography::{
    CryptProtectData, CryptUnprotectData, CRYPTPROTECT_UI_FORBIDDEN, CRYPT_INTEGER_BLOB,
};
use zeroize::{Zeroize, Zeroizing};

/// A buffer Windows allocated with `LocalAlloc` (the output of the two calls). Wiped before it
/// is freed when `secret` is set.
struct Local {
    blob: CRYPT_INTEGER_BLOB,
    secret: bool,
}

impl Local {
    fn bytes(&self) -> &[u8] {
        if self.blob.pbData.is_null() {
            return &[];
        }
        // SAFETY: on success Windows sets `pbData` to a buffer of `cbData` initialized bytes,
        // which stays allocated until `drop` frees it.
        unsafe { std::slice::from_raw_parts(self.blob.pbData, self.blob.cbData as usize) }
    }
}

impl Drop for Local {
    fn drop(&mut self) {
        if self.blob.pbData.is_null() {
            return;
        }
        if self.secret {
            // SAFETY: as in `bytes`: `cbData` writable bytes owned by this value.
            unsafe { std::slice::from_raw_parts_mut(self.blob.pbData, self.blob.cbData as usize) }.zeroize();
        }
        // SAFETY: `pbData` was allocated by CryptProtectData/CryptUnprotectData with LocalAlloc
        // (documented) and is freed exactly once, here.
        unsafe { LocalFree(self.blob.pbData.cast::<c_void>()) };
    }
}

/// A read-only input blob pointing into `data`. Windows does not write through it.
fn input(data: &[u8]) -> io::Result<CRYPT_INTEGER_BLOB> {
    let len = u32::try_from(data.len()).map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "data too large"))?;
    Ok(CRYPT_INTEGER_BLOB { cbData: len, pbData: data.as_ptr().cast_mut() })
}

/// `"Driply database key"` as a NUL-terminated UTF-16 string: the description stored (in
/// clear) inside the blob. Not secret.
fn description() -> Vec<u16> {
    "Driply database key".encode_utf16().chain(std::iter::once(0)).collect()
}

/// Encrypt `plain` for the current Windows user. `entropy` is extra data that must be given
/// again to decrypt (it keeps other programs that call DPAPI without it from decrypting the blob
/// by accident; it is not a secret).
pub fn protect(plain: &[u8], entropy: &[u8]) -> io::Result<Vec<u8>> {
    let data_in = input(plain)?;
    let entropy = input(entropy)?;
    let descr = description();
    let mut out = Local { blob: CRYPT_INTEGER_BLOB { cbData: 0, pbData: null_mut() }, secret: false };
    // SAFETY: `data_in` and `entropy` point to live slices of the stated length, borrowed for
    // the call; `descr` is NUL-terminated and alive; reserved and prompt pointers are null as
    // documented; `out.blob` is a valid place for Windows to write the result. No UI is allowed.
    let ok = unsafe {
        CryptProtectData(&data_in, descr.as_ptr(), &entropy, null(), null(), CRYPTPROTECT_UI_FORBIDDEN, &mut out.blob)
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(out.bytes().to_vec())
}

/// Decrypt a blob made by [`protect`] for the current Windows user with the same `entropy`.
/// The result is wiped when dropped; the copy Windows returned is wiped before it is freed.
pub fn unprotect(blob: &[u8], entropy: &[u8]) -> io::Result<Zeroizing<Vec<u8>>> {
    let data_in = input(blob)?;
    let entropy = input(entropy)?;
    let mut out = Local { blob: CRYPT_INTEGER_BLOB { cbData: 0, pbData: null_mut() }, secret: true };
    // SAFETY: as in `protect`; the description is not asked for (null), so Windows allocates
    // nothing else.
    let ok = unsafe {
        CryptUnprotectData(&data_in, null_mut(), &entropy, null(), null(), CRYPTPROTECT_UI_FORBIDDEN, &mut out.blob)
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(Zeroizing::new(out.bytes().to_vec()))
}
