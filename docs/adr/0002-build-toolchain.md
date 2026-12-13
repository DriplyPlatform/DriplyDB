# ADR 0002: Build toolchain and optional C backends

Status: **Accepted on 12 December 2026.**
Spec: DRIP-001 (feature matrix, core has no heavy dependencies), DRIP-011 (mobile builds from the start)

## Decision

- The project builds with stable Rust on the MSVC toolchain on Windows
  (`rustup override set stable-x86_64-pc-windows-msvc`), with Visual Studio Build
  Tools 2022 (Desktop development with C++ workload, MSVC 14.44, Windows SDK
  10.0.26100) installed on the development machine.
- redb is the default backend and is pure Rust. SQLite and LMDB are optional
  Cargo features (`sqlite`, `lmdb`) that compile C code. The CLI enables both by
  default; `--no-default-features` gives a redb-only build with no C code.
- Encryption at rest (ADR 0003) uses pure-Rust RustCrypto crates (`chacha20poly1305`, `argon2`,
  `zeroize`) and `getrandom`, so the redb-only build still contains no C code (checked with
  `cargo tree`).
- `unsafe` is confined to two blocks, each with a SAFETY comment: opening an LMDB
  environment (heed requires it) and the Windows process-counter calls in
  `driply-bench`. The compiler enforces it: `forbid(unsafe_code)` in types, core,
  memory, query and CLI; `deny(unsafe_code)` in storage with an explicit allowance
  for the LMDB module only.

## Why

The first attempt to build the supplied SQLite prototype failed because Git
Bash's `link.exe` shadowed the MSVC linker and no C compiler was installed. Build
Tools fixed that and made the three-backend comparison possible (ADR 0001).
Keeping the C engines optional keeps the default build small and portable, as
DRIP-001 asks.

## Consequences

- Anyone building the whole workspace needs a C compiler. CI must install one.
- A redb-only `driply` is 1.2 MB stripped; with SQLite it is 2.9 MB (see ADR 0001).
- Mobile builds (DRIP-011) are untested. The redb-only configuration is the one
  expected to cross-compile without extra C toolchain work.
