# Brief: independent review of Driply's encryption at rest

Version reviewed: DriplyDB 0.2.0-alpha, 12 December 2026. Requirement and design: [ADR 0003](../adr/0003-encryption-at-rest.md). Threats: [threat model](../threat-model.md) (T15, T17, T21–T27).

## Why this review

The design and the code were written, tested and measured by the same party. They use well-reviewed primitives (RustCrypto `chacha20poly1305`, `argon2`, `zeroize`, `getrandom`), but how those primitives are put together is our own design, and composition mistakes are the usual way such systems fail. Tests show the code does what we intended. They cannot show that what we intended is sound. That is what we are asking you to judge.

## Reviewer profile

Applied cryptography or secure storage engineering; able to read Rust. A few days of work for a focused review. Not needed: knowledge of Driply, databases or the storage engines.

## Scope

In scope (about 1,000 lines of Rust plus tests):

| File | What it holds |
|---|---|
| `crates/driply-storage/src/crypto.rs` | key types, key derivation, data-key wrapping, per-value seal and open |
| `crates/driply-storage/src/encrypted_backend.rs` | the wrapper around any storage engine: header handling, reserved keys, scans, rekey |
| `crates/driply-core/src/lib.rs` (`backup_with`, `rekey`, `Options::encryption`) | how the layer is reached from the public API |
| `crates/driply-cli/src/main.rs` (key flags, `keygen`, `rekey`, `backup --to-*`) | key input handling |

Out of scope: the storage engines (redb, SQLite, LMDB), DriplyQL, the benchmark harness, anything on the roadmap (server, sync, TLS, authentication).

## The design in brief

- **Per-value sealing.** XChaCha20-Poly1305, random 192-bit nonce per value. Stored form: `[0x01][nonce 24][ciphertext][tag 16]`. Associated data is `"driply/v1/value:"` followed by the value's storage key.
- **Two-level keys.** A random 256-bit data key (DEK) is made at creation. It is stored wrapped by a key-encryption key (KEK) that is either a 32-byte key from the application or a passphrase run through Argon2id (default 64 MiB, 3 iterations, 1 lane; parameters stored in the file).
- **Header.** 109 bytes, unencrypted, under the reserved storage key `0x00 "driply-encryption"`: magic and version, KDF id and parameters, salt, nonce, wrapped DEK. Everything except the wrapped key is authenticated as associated data of the wrap. Limits on KDF cost are checked before any work is done.
- **Reserved keys.** Keys beginning `0x00` cannot be written, deleted or read through the wrapper and are filtered out of scans.
- **Not encrypted, by design:** storage keys (record, event, agent and task IDs, collection and stream names), value sizes, counts, access patterns.
- **Rekey** re-wraps the same DEK under a new KEK. **Rotation** of the DEK is a copy with `backup_with`.

## Questions we most want answered

1. **Key wrapping.** Is wrapping the DEK with the same AEAD (XChaCha20-Poly1305 under the KEK, header as associated data) sound? Any issue with a KEK that is a raw application key versus an Argon2id output? Should key derivation produce separate subkeys for separate purposes?
2. **Associated data.** Does binding a value to its storage key give the protection we claim, and is the domain separation (`driply/v1/value:` for values, the header for the wrap) sufficient? Are there places where a ciphertext made for one purpose could be accepted for another, for example a sealed value stored under the reserved header key, or one table's values moved to another table?
3. **Nonces.** Random 192-bit nonces for every value under one DEK for the life of the database: any concern at the volumes we expect (billions of values)? Is the random source used correctly (`getrandom`, error handling, no fallback)?
4. **Header handling.** The header is read before anything is authenticated. Can a modified header cause harm other than refusal: wrong algorithm selection, resource exhaustion through KDF parameters (our limits: memory at most 4 GiB, iterations at most 64, lanes at most 64), a downgrade to plaintext, or an oracle distinguishing "wrong key" from "damaged header" (we return the same error for both)?
5. **Plaintext and downgrade.** Can an attacker with file write access make a database be treated as unencrypted, or as a different database? What happens if the header is deleted from a non-empty database (we expect an error, see `encrypted_backend::open`)?
6. **Rollback and deletion.** We state that these are not detected. Is the statement complete, and is there a cheap, sound improvement (for example a version counter held in the header, authenticated) that you would advise adding now rather than later, given the file format is not yet frozen for encrypted databases?
7. **Memory and key handling.** Keys and passphrases live in zeroizing buffers and are never printed. Review for copies that escape zeroization (clones, `Arc`, error messages, the CLI reading a key file or environment variable), and for anything that logs or echoes secrets.
8. **Failure behaviour.** Authentication failure on a value returns `corruption`; wrong key returns `unauthorized`. Is anything returned or logged that helps an attacker? Can any malformed input cause a panic or partial plaintext return?
9. **Metadata leakage.** Is our list in ADR 0003 complete? In particular, does the layout of encrypted values (41-byte constant overhead, no padding) or the scan behaviour leak more than we state?
10. **Backups and conversion.** `backup` keeps encryption; `backup_with` can change key, change DEK or write plaintext (`--to-plaintext` only). Any path where plaintext or the old DEK could survive unintentionally, including temporary files and half-written backups after a crash?
11. **Anything we did not think to ask.**

## What exists already (evidence to start from)

- Published XChaCha20-Poly1305 test vector (draft-irtf-cfrg-xchacha-03, A.3.1) as a test.
- Every single-bit flip and every truncation of a sealed value is detected; every bit flip of the header is detected.
- Planted-secret search across every file of every backend, with an unencrypted control that proves the search finds secrets.
- The full acceptance suite runs a second time per backend with encryption on.
- Process-kill durability tests with encryption, 40 clean runs.
- Mutation checks: removing encryption, or dropping the storage key from the associated data, fails tests.
- Benchmarks in `docs/bench/encryption-*`.

To run: `cargo test --workspace --all-features` (about 1 to 2 minutes after building). Timing probe: `cargo test --release -p driply-storage crypto::speed -- --ignored --nocapture`.

## Known limitations (no need to report these, but tell us if you disagree with the assessment)

IDs, names and sizes visible. No key recovery or key slots. Rekey is not revocation. No rollback or deletion detection. No protection against a hostile host process, swap, core dumps or side channels. No FIPS-approved algorithm. Not tested on mobile hardware. Windows is the only platform measured.

## Ground rules

- Use only the repository and these documents. Do not use real customer data (there is none). Test databases are throwaway files.
- Please report findings in three groups: **breaks the stated guarantee**, **weakens it or is unsafe by default**, **advice**. For each: where, what, how to reproduce or reason about it, and a suggested fix.
- Keep anything exploitable private until we have fixed it. Tell us how you want to be credited, if at all.
- Please do not edit the repository; send changes as patches or descriptions.

## What we will do with the result

Fix breaks before any release. Record every finding, and our answer to it, in ADR 0003. The format of encrypted files stays unfrozen (no encrypted golden fixtures exist yet) until your review is back, so a format change you recommend costs nothing in compatibility.

## Open decisions for the owner before sending

- Who the reviewer is, and under what terms (confidentiality, fee, timing).
- Whether the visible-metadata answer for the intended customers is already known; it would let the reviewer judge the design against a real requirement rather than a guess.
