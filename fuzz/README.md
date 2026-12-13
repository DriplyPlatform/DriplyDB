# Coverage-guided fuzzing (cargo-fuzz)

Optional and nightly-only. Not part of the workspace, so `cargo build` and
`cargo test --workspace` never touch it. The always-on check is the deterministic
`tests/fuzz_like.rs` in each crate; this directory is for longer, coverage-guided runs.

Targets: `ql_parse` (DriplyQL text), `value_decode` (stored value bytes and the envelope),
`crypto_open` (encryption header and sealed values).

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
