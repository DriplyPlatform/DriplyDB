# Coverage-guided fuzzing (cargo-fuzz)

Optional and nightly-only. Not part of the workspace, so `cargo build` and
`cargo test --workspace` never touch it. The always-on check is the deterministic
`tests/fuzz_like.rs` in each crate; this directory is for longer, coverage-guided runs.

Targets: `ql_parse` (DriplyQL text), `value_decode` (stored value bytes and the envelope),
`crypto_open` (encryption header and sealed values), and `ql_differential` (DriplyQL
*execution*: the bytes become writes and queries, run on redb and on SQLite, and the two
must agree; see below).

`ql_differential` shares its checker with the in-tree test
`crates/driply-ql/tests/backend_differential.rs` (`crates/driply-ql/tests/qldiff/mod.rs`).
Per input it decodes puts and deletes over up to three transactions (every value type,
odd record IDs), up to eight queries (structured, or a token soup) with `$parameters`, scan bounds and
collection permissions, and whether the queries run in a snapshot or inside the still-open
last write transaction. It panics if redb and SQLite differ in any write result, row,
`count`, records read, or error; if the stored data differs from an in-memory model
(full scans, paged scans, point reads); or if a query and the same query behind a leading
`limit 9223372036854775807` (no pushdown, point lookup, early stop or count-while-reading)
return different rows, or only the planned form fails. The databases stay open across
inputs (one per backend, emptied at the start of each input) because creating files for
every input ran at about ten inputs a second; a run leaves those two files, plus SQLite's
`-wal`/`-shm`, in the temp folder as `driply-qldiff-<pid>-*`.

The in-tree test also adds, for a 0xFF first byte, 990 to 1019 records so scans cross the
executor's 1000-row page. The fuzz target leaves that out: under ASan on Windows such an
input took about four seconds (and the next input's cleanup another second), and
libFuzzer kept them for their coverage until the first ten-minute run managed 1,106
inputs in all (slowest 15 s). That run is not counted below.

`-s none` (no sanitizer) does not link on Windows/MSVC: the sanitizer-coverage section
symbols come from the ASan runtime.

```powershell
cargo install cargo-fuzz
rustup toolchain install nightly --profile minimal
cd fuzz
cargo +nightly fuzz run ql_parse -- -max_total_time=60
```

On Windows/MSVC the fuzz binaries need the AddressSanitizer runtime DLL on `PATH`, or they
exit with `0xc0000135` (STATUS_DLL_NOT_FOUND). It ships with Visual Studio Build Tools, e.g.
`...\VC\Tools\MSVC\<version>\bin\Hostx64\x64\clang_rt.asan_dynamic-x86_64.dll`.

## Runs so far

13 Dec 2026, Windows/MSVC, nightly, ASan, 4 minutes per target, all three at once, no
crash, hang or memory-limit hit (2 GiB limit):

| Target | Executions | Coverage points | Corpus |
|---|---|---|---|
| `ql_parse` | 2.48 M | 491 | 559 inputs |
| `value_decode` | 2.34 M | 368 | 402 inputs |
| `crypto_open` | 1.41 M | 458 | 41 inputs |

This is a short run. Coverage was still being found for the first two targets near the end,
so it shows no bug within those minutes, not that none exists. The corpora are not committed.

13 Dec 2026, a second run, 1 hour per target, all three at once, continuing from the corpora
above (the machine was also running builds and tests, so executions per second are lower):
no crash, hang or memory-limit hit.

| Target | Executions | Coverage points | Corpus |
|---|---|---|---|
| `ql_parse` | 18.4 M | 537 (was 491) | 609 inputs |
| `value_decode` | 16.2 M | 377 (was 368) | 402 inputs |
| `crypto_open` | 16.7 M | 458 (unchanged) | 41 inputs |

`crypto_open` found nothing new after the first minutes, so its reachable code looks
exhausted for this fuzzer. `ql_parse` was still finding new coverage late in the hour
(last new input at about 17.1 M executions of 18.4 M). No finding is not a proof of none.

13 Dec 2026, `ql_differential` (new), 10 minutes, Windows/MSVC, nightly, ASan, alone on the
machine, continuing from the corpus of the discarded bulk run: no crash, mismatch, hang or
memory-limit hit.

| Target | Executions | Coverage points | Corpus |
|---|---|---|---|
| `ql_differential` | 43.6 K (72 a second) | 6,243 | 966 inputs |

New coverage was still being found at the end (1,008 new inputs in the run). libFuzzer's
length control had only raised the input length limit to 29 bytes by then, so every data
set and query list was small: about 14 bytes for writes and 14 for queries. A longer run, or
`-len_control=0 -max_len=1024`, would reach bigger data sets. The seeded in-tree test uses
inputs of 16 to 615 bytes.

13 Dec 2026, `ql_differential`, 1 hour, `-len_control=0 -max_len=1024`, Windows/MSVC,
nightly, ASan, from an empty corpus (the 10-minute corpus stayed in a deleted worktree).
The machine was also running two test sessions, so executions per second are low. No crash,
mismatch, hang or memory-limit hit; `fuzz/artifacts/ql_differential` is empty.

| Target | Executions | Coverage points | Corpus |
|---|---|---|---|
| `ql_differential` | 103.5 K (28 a second) | 6,467 | 1,734 inputs, about 200 bytes each on average |

Inputs now reach up to 1,024 bytes, so data sets and query lists are larger than in the
10-minute run. Coverage was still growing at the end (2,220 new inputs in the run).
