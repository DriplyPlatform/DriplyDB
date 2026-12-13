//! Owner-only permissions for the files Driply creates (docs/threat-model.md T31).
//!
//! A database, a backup (and its `.partial` file before the rename) and a key file
//! written by the CLI are created readable and writable by their owner only:
//!
//! * Unix: mode 0600, passed to `open(2)` itself (the umask can only remove bits).
//! * Windows: a protected DACL (nothing inherited from the folder) granting full
//!   control to the current user and to SYSTEM, passed to `CreateFileW` itself.
//!
//! Either way the restriction is part of the create call: there is no moment when the
//! file exists with wider access. Driply creates no directories.
//!
//! Files that already exist are never changed: an application may share a database
//! with another account on purpose, and opening it must not silently take that away.
//!
//! Engine sidecar files (SQLite `-wal`/`-shm`, LMDB `-lock`) are created by the engine.
//! On Unix SQLite gives them the main file's mode and heed creates LMDB's files 0600,
//! so nothing more is needed. On Windows both engines call `CreateFileW` without a
//! descriptor, so the file would inherit the folder's permissions; Driply therefore
//! creates any missing sidecar first, empty, with a copy of the main file's DACL, and
//! the engine opens that. SQLite deletes `-wal` and `-shm` when the last connection
//! closes, so this happens on every open.

use crate::{BackendKind, BackendOptions};
use std::fs::File;
use std::io;
use std::path::Path;

#[cfg(windows)]
#[doc(hidden)]
pub mod windows;

/// Create a new file at `path` that only its owner (and, on Windows, SYSTEM) can read
/// or write, open for reading and writing. Fails with `AlreadyExists` if `path` exists.
pub fn create_new(path: &Path) -> io::Result<File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::OpenOptions::new().read(true).write(true).create_new(true).mode(0o600).open(path)
    }
    #[cfg(windows)]
    {
        windows::create_new_owner_only(path)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = path;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "owner-only files are not implemented on this platform; set owner_only to false",
        ))
    }
}

/// Before an engine opens `path`: create the main file owner-only if it is missing
/// and may be created, and (Windows) create missing sidecars with its DACL.
pub(crate) fn prepare(kind: BackendKind, path: &Path, opts: &BackendOptions) -> driply_types::Result<()> {
    if !opts.owner_only {
        return Ok(());
    }
    if opts.create {
        match create_new(path) {
            Ok(_) => {}
            // Existing files keep the permissions they have.
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.into()),
        }
    }
    #[cfg(windows)]
    if path.exists() {
        for side in kind.sidecar_files(path) {
            match windows::create_new_like(&side, path) {
                Ok(_) => {}
                // In use by another connection or process, or left by an earlier one.
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    #[cfg(not(windows))]
    let _ = kind;
    Ok(())
}

/// Check that `path` is accessible to its owner only: on Unix no group or other mode
/// bits; on Windows a present, protected DACL whose every allow entry names the
/// current user or SYSTEM. `Err` describes what was found. For tests and diagnostics.
#[doc(hidden)]
pub fn check(path: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(path).map_err(|e| format!("{}: {e}", path.display()))?.permissions().mode();
        if mode & 0o077 != 0 {
            return Err(format!("{}: mode {:o} gives access beyond the owner", path.display(), mode & 0o777));
        }
        Ok(())
    }
    #[cfg(windows)]
    {
        let fail = |e: io::Error| format!("{}: {e}", path.display());
        let user = windows::current_user_sid().map_err(fail)?;
        let dacl = windows::read_dacl(path).map_err(fail)?;
        let mut problems = Vec::new();
        if !dacl.present {
            problems.push("NULL DACL (everyone has full access)".to_string());
        }
        if !dacl.protected {
            problems.push("DACL is not protected (inherits from the folder)".to_string());
        }
        let mut user_allowed = false;
        for ace in &dacl.aces {
            match ace.ace_type {
                windows::ACCESS_DENIED => {}
                windows::ACCESS_ALLOWED if ace.sid == user => user_allowed = true,
                windows::ACCESS_ALLOWED if ace.sid == windows::SYSTEM_SID => {}
                windows::ACCESS_ALLOWED => {
                    problems.push(format!("{} ({}) is allowed {:#x}", ace.sid, name(&ace.sid), ace.mask))
                }
                other => problems.push(format!("unexpected ACE type {other}")),
            }
        }
        if dacl.present && !user_allowed {
            problems.push(format!("the owner {user} has no access entry"));
        }
        if problems.is_empty() {
            Ok(())
        } else {
            Err(format!("{}: {}", path.display(), problems.join("; ")))
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        Err(format!("{}: owner-only check not implemented on this platform", path.display()))
    }
}

/// A readable name for the well-known SIDs a test failure is most likely to show.
#[cfg(windows)]
fn name(sid: &str) -> &'static str {
    match sid {
        "S-1-1-0" => "Everyone",
        "S-1-5-11" => "Authenticated Users",
        "S-1-5-32-545" => "Users",
        "S-1-5-32-544" => "Administrators",
        "S-1-3-0" => "Creator Owner",
        "S-1-5-18" => "SYSTEM",
        _ => "another account",
    }
}
