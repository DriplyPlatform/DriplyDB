//! Helpers shared by the ABI tests. Everything here goes through the exported
//! functions exactly as a C caller would.
#![allow(dead_code)]

use driply_ffi::*;
use serde_json::Value as Json;
use std::ffi::CStr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

/// "Not given", for optional arguments.
pub const NONE: DriplyStr = DriplyStr { ptr: std::ptr::null(), len: 0 };

pub fn s(text: &str) -> DriplyStr {
    DriplyStr { ptr: text.as_ptr(), len: text.len() }
}

pub fn b(bytes: &[u8]) -> DriplyStr {
    DriplyStr { ptr: bytes.as_ptr(), len: bytes.len() }
}

pub fn empty_buf() -> DriplyBuf {
    DriplyBuf { ptr: std::ptr::null_mut(), len: 0 }
}

/// A private temporary directory, removed when dropped.
pub struct Tmp(PathBuf);

impl Tmp {
    pub fn new(name: &str) -> Tmp {
        static N: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "driply-ffi-{name}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Tmp(dir)
    }
    pub fn file(&self, name: &str) -> String {
        self.0.join(name).to_str().unwrap().to_string()
    }
}

impl Drop for Tmp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub fn last_error() -> (i32, String) {
    let code = driply_last_error_code();
    // SAFETY: a zero-terminated string owned by the library, copied before the next call.
    let message = unsafe { CStr::from_ptr(driply_last_error_message()) }.to_str().unwrap().to_string();
    (code, message)
}

pub fn name_of(code: i32) -> &'static str {
    // SAFETY: a static zero-terminated string.
    unsafe { CStr::from_ptr(driply_error_name(code)) }.to_str().unwrap()
}

/// Assert a call failed with `code`, that the per-thread error agrees, and return the message.
#[track_caller]
pub fn expect_err(returned: i32, code: i32) -> String {
    let (last, message) = last_error();
    assert_eq!(returned, code, "expected {}, got {}: {message}", name_of(code), name_of(returned));
    assert_eq!(last, code);
    assert!(!message.is_empty(), "an error must carry a message");
    message
}

#[track_caller]
pub fn ok(returned: i32) {
    assert_eq!(returned, DRIPLY_OK, "{}: {}", name_of(returned), last_error().1);
}

/// Read the JSON out of a buffer and give the buffer back.
#[track_caller]
pub fn take(buf: &mut DriplyBuf) -> Json {
    assert!(!buf.ptr.is_null(), "expected a result buffer");
    // SAFETY: the library filled `buf` with `len` bytes plus a trailing zero.
    let json = unsafe {
        let bytes = std::slice::from_raw_parts(buf.ptr, buf.len + 1);
        assert_eq!(bytes[buf.len], 0, "the buffer must end with a zero byte");
        serde_json::from_slice(&bytes[..buf.len]).expect("result is JSON")
    };
    // SAFETY: filled by the library, unchanged.
    unsafe { driply_buf_free(buf) };
    assert!(buf.ptr.is_null());
    json
}

pub fn open_with(path: &str, options: Option<&str>, key_kind: i32, key: DriplyStr) -> Result<u64, i32> {
    let mut db = 77;
    // SAFETY: every argument points at live memory for the length of the call.
    let code = unsafe { driply_open(s(path), options.map_or(NONE, s), key_kind, key, &mut db) };
    if code == DRIPLY_OK {
        assert_ne!(db, 0);
        Ok(db)
    } else {
        assert_eq!(db, 0, "the output handle must be 0 after a failed open");
        Err(code)
    }
}

#[track_caller]
pub fn open(path: &str) -> u64 {
    open_with(path, None, DRIPLY_KEY_NONE, NONE)
        .unwrap_or_else(|code| panic!("open: {}: {}", name_of(code), last_error().1))
}

#[track_caller]
pub fn put(target: u64, collection: &str, id: &str, json: &str) -> u64 {
    let mut version = 0;
    // SAFETY: as above.
    ok(unsafe { driply_put(target, s(collection), s(id), s(json), &mut version) });
    version
}

#[track_caller]
pub fn get(target: u64, collection: &str, id: &str) -> Option<Json> {
    let (mut buf, mut found) = (empty_buf(), -1);
    // SAFETY: as above.
    ok(unsafe { driply_get(target, s(collection), s(id), &mut buf, &mut found) });
    match found {
        1 => Some(take(&mut buf)),
        0 => {
            assert!(buf.ptr.is_null() && buf.len == 0);
            None
        }
        other => panic!("out_found was {other}"),
    }
}

#[track_caller]
pub fn begin(db: u64) -> u64 {
    let mut txn = 0;
    // SAFETY: as above.
    ok(unsafe { driply_txn_begin(db, 0, &mut txn) });
    assert_ne!(txn, 0);
    txn
}
