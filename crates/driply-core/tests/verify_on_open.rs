//! `Options::verify_on_open` (docs/threat-model.md T28): a damaged redb file is refused
//! with an error instead of risking a panic. The exhaustive version, on 3000 damaged
//! files, is in driply-storage/tests/power_loss.rs; this checks the option end to end
//! through `Db::open` on a real file, and that other engines accept it.

use driply_core::{BackendKind, Db, Durability, Options, Read as _, Value};
#[cfg(not(debug_assertions))]
use std::panic::{catch_unwind, AssertUnwindSafe};

fn temp(tag: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("driply-verify-{}-{tag}.drip", std::process::id()))
}

fn fill(path: &std::path::Path, kind: BackendKind) {
    let db = Db::open(path, Options { backend: kind, durability: Durability::Durable, ..Options::default() }).unwrap();
    for batch in 0..20 {
        db.update(|tx| {
            for i in 0..50 {
                tx.put(
                    "things",
                    &format!("id-{batch}-{i}"),
                    &Value::from(format!("value {batch} {i} {}", "x".repeat(200))),
                )?;
            }
            Ok(())
        })
        .unwrap();
    }
}

#[test]
fn every_engine_opens_a_healthy_file_with_verification_on() {
    for kind in BackendKind::available() {
        let p = temp(&format!("ok-{}", kind.as_str()));
        fill(&p, kind);
        let db = Db::open(&p, Options { create: false, verify_on_open: true, ..Options::default() }).unwrap();
        assert!(db.read().unwrap().get("things", "id-3-7").unwrap().is_some(), "{}", kind.as_str());
        drop(db);
        for s in kind.sidecar_files(&p).into_iter().chain([p.clone()]) {
            let _ = std::fs::remove_file(s);
        }
    }
}

/// Release builds only. In a debug build the same bytes are refused far less often
/// (1 of 40 against 21 of 40 here); the cause is not understood, and redb has debug-only
/// code that runs at open. Verification is therefore only claimed for release builds.
#[cfg(not(debug_assertions))]
#[test]
fn a_damaged_redb_file_is_refused_not_panicked_when_verified() {
    let p = temp("damage");
    fill(&p, BackendKind::Redb);
    let valid = std::fs::read(&p).unwrap();
    let mut refused = 0;
    // Damage a byte at 40 places spread through the file, one file at a time.
    for n in 0..40usize {
        let at = (valid.len() * n / 40) + 17;
        let mut bytes = valid.clone();
        bytes[at.min(valid.len() - 1)] ^= 0x40;
        std::fs::write(&p, &bytes).unwrap();
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            Db::open(&p, Options { create: false, verify_on_open: true, ..Options::default() })
                .map(|db| db.read().unwrap().get("things", "id-3-7").unwrap().is_some())
        }));
        match outcome {
            Err(_) => panic!("panic on damage at byte {at}"),
            Ok(Err(e)) => {
                assert_eq!(e.code(), "corruption", "byte {at}: {e}");
                refused += 1;
            }
            Ok(Ok(found)) => assert!(found, "byte {at}: opened but lost data"),
        }
    }
    assert!(refused >= 20, "only {refused} of 40 were refused; damage may be landing in unused space");
    let _ = std::fs::remove_file(&p);
}

/// The first byte of a page says what kind of page it is, and is the byte redb trusts
/// before it has checked anything. Flip it in every page of a file, one page at a time.
///
/// Release builds only: redb itself contains a walk over all pages that exists only
/// when `debug_assertions` are on, and it panics on exactly this damage even with
/// verification requested. So in a debug build, verification is NOT a guarantee.
#[cfg(not(debug_assertions))]
#[test]
fn damage_to_the_first_byte_of_any_page_is_refused_when_verified() {
    let p = temp("pageflip");
    fill(&p, BackendKind::Redb);
    let valid = std::fs::read(&p).unwrap();
    let (mut refused, mut intact) = (0, 0);
    for page in 0..valid.len() / 4096 {
        let mut bytes = valid.clone();
        bytes[page * 4096] ^= 0x41;
        std::fs::write(&p, &bytes).unwrap();
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            Db::open(&p, Options { create: false, verify_on_open: true, ..Options::default() })
                .map(|db| db.read().unwrap().get("things", "id-3-7").unwrap().is_some())
        }));
        match outcome {
            Err(_) => panic!("panic when the first byte of page {page} was damaged"),
            Ok(Err(e)) => {
                assert_eq!(e.code(), "corruption", "page {page}: {e}");
                refused += 1;
            }
            Ok(Ok(found)) => {
                assert!(found, "page {page}: opened but lost data");
                intact += 1;
            }
        }
    }
    assert!(refused > intact, "refused {refused}, opened {intact}");
    let _ = std::fs::remove_file(&p);
}
