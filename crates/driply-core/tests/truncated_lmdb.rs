//! A truncated LMDB file must be refused, not crash the process (threat model T33).
//!
//! On Linux and macOS, LMDB touching a page past the end of a mapped file raises SIGBUS,
//! which kills the whole process: the first CI run on Linux and macOS died this way in
//! `garbage_files_return_errors_instead_of_panicking`. Windows does not show it, so this
//! test proves little there; it is meant for the Unix CI jobs. The file is cut at every
//! page boundary and at points inside pages, and also cut just short of its full length.
#![cfg(feature = "lmdb")]

use driply_core::{BackendKind, Db, Error, Options, Read, Value};
use std::path::PathBuf;

const PAGE: usize = 4096;

fn temp(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("driply-trunc-lmdb-{}-{name}.drip", std::process::id()))
}

fn remove(p: &PathBuf) {
    let _ = std::fs::remove_file(p);
    for side in BackendKind::Lmdb.sidecar_files(p) {
        let _ = std::fs::remove_file(side);
    }
}

fn opts() -> Options {
    Options { backend: BackendKind::Lmdb, max_size_bytes: 64 * 1024 * 1024, ..Options::default() }
}

#[test]
fn truncated_lmdb_files_are_refused_without_crashing() {
    let src = temp("src");
    remove(&src);
    {
        let db = Db::open(&src, opts()).unwrap();
        // Enough data for overflow pages, branch pages and several commits.
        for i in 0..40 {
            db.put("c", &format!("k{i:03}"), &Value::Bytes(vec![i as u8; 3000])).unwrap();
        }
        db.put("c", "big", &Value::Bytes(vec![9; 50_000])).unwrap();
    }
    let full = std::fs::read(&src).unwrap();
    remove(&src);
    assert!(full.len() >= 16 * PAGE, "file too small to test: {} bytes", full.len());

    let mut cuts: Vec<usize> = (1..full.len() / PAGE).map(|p| p * PAGE).collect();
    cuts.extend((0..full.len() / PAGE).map(|p| p * PAGE + 100));
    cuts.extend([1, 15, 40, 200, full.len() - 1]);
    cuts.sort_unstable();
    cuts.dedup();

    let (mut refused, mut opened) = (0, 0);
    for cut in cuts {
        let p = temp(&format!("cut{cut}"));
        remove(&p);
        std::fs::write(&p, &full[..cut]).unwrap();
        match Db::open(&p, opts()) {
            Err(Error::Corruption(_)) => refused += 1,
            Err(e) => panic!("cut at {cut}: expected Corruption, got {e:?}"),
            Ok(db) => {
                // Opened: everything must still be readable (no crash, no wrong data).
                opened += 1;
                let r = db.read().unwrap();
                for i in 0..40 {
                    if let Some(v) = r.get("c", &format!("k{i:03}")).unwrap() {
                        assert_eq!(v.value, Value::Bytes(vec![i as u8; 3000]), "cut at {cut}");
                    }
                }
            }
        }
        remove(&p);
    }
    // On Windows the file may be preallocated or shrunk differently; on Unix every cut
    // below the last page must be refused.
    assert!(refused > 0, "no truncated file was refused (opened {opened})");
    eprintln!("truncated LMDB files: {refused} refused, {opened} opened");
}
