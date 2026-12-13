#![no_main]
use driply_core::BackendKind;
use libfuzzer_sys::fuzz_target;

// The checker is shared with the in-tree test `crates/driply-ql/tests/backend_differential.rs`.
#[path = "../../crates/driply-ql/tests/qldiff/mod.rs"]
mod qldiff;

// The bytes become a data set, writes and DriplyQL queries. They run on redb and on
// SQLite, each in a fresh temporary file; any difference in rows, counts, records read,
// or error versus no error panics, as does a difference from the in-memory model of the
// data or between a query and its unoptimized form.
fuzz_target!(|data: &[u8]| {
    // No bulk (multi-page) inputs: see `qldiff::check`.
    qldiff::check(data, &[BackendKind::Redb, BackendKind::Sqlite], false);
});
