//! DriplyQL execution on redb against the same on SQLite (DRIP-004, DRIP-008).
//!
//! The in-tree, always-on twin of `fuzz/fuzz_targets/ql_differential.rs`: both feed bytes
//! to the shared checker in `qldiff/mod.rs`, here from a seeded xorshift generator so a
//! failure replays exactly. See that module for what is generated and compared.
//!
//! Unlike `differential.rs` (DriplyQL against hand-written SQL over well-typed data),
//! this covers every value type, explicit nulls, type errors, bad parameters, scan
//! bounds, unknown and unauthorized collections, malformed query text, queries inside
//! an open write transaction, and scans longer than one 1000-record page. Its oracle
//! is the other backend, an in-memory model of the stored data, and the unoptimized
//! form of each query.

mod qldiff;

use driply_core::BackendKind;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
}

fn bytes(seed: u64, i: u64) -> Vec<u8> {
    let mut rng = Rng((seed ^ i.wrapping_mul(0x9E37_79B9_7F4A_7C15)) | 1);
    let len = 16 + (rng.next() % 600) as usize;
    (0..len).map(|_| rng.next() as u8).collect()
}

#[test]
fn redb_and_sqlite_agree_on_random_queries() {
    assert!(BackendKind::Sqlite.is_available(), "this test needs the sqlite backend compiled in");
    let kinds = [BackendKind::Redb, BackendKind::Sqlite];
    let mut total = qldiff::Stats::default();
    let (mut inputs, mut in_write_txn) = (0, 0);
    for seed in [1u64, 2, 3, 0xFACE, 20_261_213] {
        for i in 0..80 {
            let s = qldiff::check(&bytes(seed, i), &kinds, false);
            inputs += 1;
            in_write_txn += usize::from(s.in_write_txn);
            total.queries += s.queries;
            total.nonempty += s.nonempty;
            total.empty += s.empty;
            total.errors += s.errors;
            total.metamorphic += s.metamorphic;
            total.index_plans += s.index_plans;
        }
    }
    // A comparison of empty answers or of errors alone proves little: require a real
    // share of each outcome.
    qldiff::close_databases();
    let t = total;
    eprintln!("{inputs} inputs, {in_write_txn} in a write transaction: {t:?}");
    assert!(t.nonempty * 3 > t.queries, "only {} of {} queries returned rows ({t:?})", t.nonempty, t.queries);
    assert!(t.errors * 10 > t.queries, "only {} of {} queries failed ({t:?})", t.errors, t.queries);
    assert!(t.empty > 0 && t.metamorphic * 4 > t.queries, "weak coverage: {t:?}");
    // The indexed databases must really answer through indexes, or the comparison is empty.
    assert!(t.index_plans * 20 > t.queries, "only {} of {} queries used an index ({t:?})", t.index_plans, t.queries);
    assert!(in_write_txn * 10 > inputs, "only {in_write_txn} of {inputs} inputs queried inside a write transaction");
}

#[test]
fn redb_and_sqlite_agree_across_scan_pages() {
    let kinds = [BackendKind::Redb, BackendKind::Sqlite];
    let mut nonempty = 0;
    for i in 0..3 {
        let mut b = bytes(77, i);
        b[0] = 0xFF; // with bulk allowed: 990..1019 extra records, so scans cross the 1000-row page
        let s = qldiff::check(&b, &kinds, true);
        assert!(s.bulk);
        nonempty += s.nonempty;
    }
    qldiff::close_databases();
    assert!(nonempty > 0, "no bulk query returned rows");
}
