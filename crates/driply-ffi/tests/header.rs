//! The checked-in C header must describe exactly what the library exports.
//!
//! `include/driply.h` is generated from the Rust source by cbindgen. This test
//! generates it again and fails if the two differ, so nobody can change, add or
//! remove an exported function without the header following.
//!
//! To update the header after an intended change:
//!   DRIPLY_UPDATE_HEADER=1 cargo test -p driply-ffi --test header

use std::collections::BTreeSet;
use std::path::PathBuf;

fn crate_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn generate() -> String {
    let dir = crate_dir();
    let config = cbindgen::Config::from_file(dir.join("cbindgen.toml")).expect("cbindgen.toml");
    let mut out = Vec::new();
    cbindgen::Builder::new()
        .with_crate(&dir)
        .with_config(config)
        .generate()
        .expect("cbindgen could not read the crate")
        .write(&mut out);
    // A Windows checkout may give the sources (and so cbindgen's copy of their comments)
    // Windows line endings; the checked-in header always uses \n.
    String::from_utf8(out).unwrap().replace("\r\n", "\n")
}

/// Names of the form `driply_xyz(` in a text.
fn function_names(text: &str, before: &str) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for (at, _) in text.match_indices(before) {
        let rest = &text[at + before.len()..];
        let name: String = rest.chars().take_while(|c| c.is_ascii_alphanumeric() || *c == '_').collect();
        if name.starts_with("driply_") && rest[name.len()..].starts_with('(') {
            names.insert(name);
        }
    }
    names
}

#[test]
fn the_checked_in_header_matches_the_exported_functions() {
    let path = crate_dir().join("include").join("driply.h");
    let generated = generate();
    if std::env::var_os("DRIPLY_UPDATE_HEADER").is_some() {
        std::fs::write(&path, &generated).unwrap();
    }
    // Git may check the file out with Windows line endings.
    let on_disk = std::fs::read_to_string(&path).expect("include/driply.h is missing").replace("\r\n", "\n");
    assert!(
        on_disk == generated,
        "include/driply.h is out of date. Regenerate it with\n  \
         DRIPLY_UPDATE_HEADER=1 cargo test -p driply-ffi --test header\nand review the difference."
    );
}

/// A second, independent check that does not trust cbindgen: every `#[no_mangle]`
/// function in the source is declared in the header, and nothing else is.
#[test]
fn the_header_declares_every_exported_function_and_no_other() {
    let source = std::fs::read_to_string(crate_dir().join("src").join("abi.rs")).unwrap();
    let mut exported = BTreeSet::new();
    let mut after_no_mangle = false;
    for line in source.lines() {
        let line = line.trim();
        if line == "#[no_mangle]" {
            after_no_mangle = true;
        } else if after_no_mangle {
            let name = line.split("fn ").nth(1).and_then(|rest| rest.split('(').next()).expect("fn after #[no_mangle]");
            assert!(line.contains("extern \"C\""), "{name} is #[no_mangle] but not extern \"C\"");
            exported.insert(name.to_string());
            after_no_mangle = false;
        }
    }
    let header = std::fs::read_to_string(crate_dir().join("include").join("driply.h")).unwrap();
    let declared: BTreeSet<String> =
        function_names(&header, " ").into_iter().chain(function_names(&header, "*")).collect();
    assert!(exported.len() >= 30, "found only {} exported functions; the scan is broken", exported.len());
    assert_eq!(exported, declared);
    // Every function defined `extern "C"` is exported (a callback type such as
    // `driply_progress_fn` names `extern "C" fn` too, but is not a definition).
    let defined =
        source.lines().filter(|l| l.trim_start().starts_with("pub ") && l.contains("extern \"C\" fn ")).count();
    assert_eq!(defined, exported.len(), "an extern \"C\" fn lacks #[no_mangle]");
}

#[test]
fn the_header_states_the_abi_version_and_the_seven_error_codes() {
    let header = std::fs::read_to_string(crate_dir().join("include").join("driply.h")).unwrap();
    for (name, value) in [
        ("DRIPLY_ABI_VERSION", i64::from(driply_ffi::DRIPLY_ABI_VERSION)),
        ("DRIPLY_ABI_MINOR", i64::from(driply_ffi::DRIPLY_ABI_MINOR)),
        ("DRIPLY_OK", 0),
        ("DRIPLY_CONFLICT", 1),
        ("DRIPLY_INVALID_INPUT", 2),
        ("DRIPLY_UNAUTHORIZED", 3),
        ("DRIPLY_QUOTA_EXHAUSTED", 4),
        ("DRIPLY_CORRUPTION", 5),
        ("DRIPLY_IO", 6),
        ("DRIPLY_CANCELLED", 7),
        ("DRIPLY_INTERNAL", 99),
    ] {
        assert!(header.contains(&format!("#define {name} {value}\n")), "{name} must be {value} in the header");
    }
    assert_eq!(driply_ffi::driply_abi_version(), driply_ffi::DRIPLY_ABI_VERSION);
    assert_eq!(driply_ffi::driply_abi_minor(), driply_ffi::DRIPLY_ABI_MINOR);
}
