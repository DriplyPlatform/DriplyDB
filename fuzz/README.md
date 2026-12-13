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
