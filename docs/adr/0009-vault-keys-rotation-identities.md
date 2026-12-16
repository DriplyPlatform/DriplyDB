# ADR 0009: Vault: key custody, data-key rotation, agent identities and audited key access

Status: **Part 1 (key custody) built, 15 December 2026; extended 16 December 2026 with export, a Windows DPAPI key file and a Linux CI keystore job (owner decisions O2 to O4). Parts 2 to 4 are a design proposal, not built, not reviewed.**
Like ADR 0003, this was written by the implementer and needs the independent review of T27 before it is relied on.
Spec: DRIP-016 (Vault), DRIP-008
Related: ADR 0003 (encryption at rest), ADR 0004 (format migrations), ADR 0005 (server, decision 7: key file),
`docs/threat-model.md` (T22 to T27, T50 to T59), `crates/driply-vault`

## Words used here

- **Data key (DEK):** the random 256-bit key inside a database file that seals every value (ADR 0003).
- **Key-encryption key (KEK):** the key the application supplies. It only unlocks (unwraps) the data key. Today it is a
  raw 32-byte key or a passphrase.
- **Rekey:** replace the KEK. Instant; no value is rewritten. Exists today (`Db::rekey`).
- **Rotation:** replace the DEK. Every value must be re-sealed. Does not exist today, except by copying the database
  with `backup_with`.

## Part 1, built: where the KEK comes from

`crates/driply-vault` produces the `Encryption` value that `driply_core::Options::encryption` already accepts, behind one
trait, `KeyProvider`:

| Provider | Store | Notes |
|---|---|---|
| `KeystoreKey` | Windows Credential Manager | Generic credential `driply/db-key/<name>`, **local persistence** (does not roam with a domain profile; the crate's own default is roaming and was overridden, checked by a test). Windows protects it with DPAPI for the signed-in user. |
| | macOS login Keychain | Service `driply-db-key`, account `<name>`. Compiles in CI; **never run** (no Mac here). |
| | Linux / FreeBSD Secret Service | GNOME Keyring or KWallet over D-Bus (`secret-service` 6 on zbus 6, pure Rust, encrypted DH transfer session), attributes `service=driply-db-key`, `username=<name>`. On a headless server there is none; the error says so and points to key files. Checked on Linux (WSL, headless): the error path only. |
| `DpapiKeyFile` (Windows) | a file holding the key encrypted with DPAPI for the current user | Added 16 December 2026 (owner decision O3). Owner-only file; format below. |
| `KeyFile` | a file, 32 raw bytes or 64 hex characters | what `driply keygen` and `driply-vault export` write, owner-only (T31); the key is in clear |
| `Passphrase` | a string or an environment variable | Argon2id in the database (ADR 0003) |

A keystore entry is 40 bytes: the marker `DRIPKEY1` and the key. The marker lets `check` refuse a foreign secret saved
under the same name, and lets a later format (for example one with a key ID, Part 2) be told apart.

The `driply-vault` command has `store` (`--generate`, `--stdin`, `--from-key-file`, or a prompt without echo, asked
twice), `check` (optionally `--db FILE` to prove the key opens it) and `remove --yes`. Keys are never accepted as
arguments and never printed. `store` refuses to overwrite without `--replace`.

Added on 16 December 2026 (still key custody; not the rotation design of Part 2):

- **`export NAME --to-key-file FILE`** (owner decision O2): copies a keystore key into a new key file in the `driply
  keygen` format, created owner-only (T31) and never over an existing file; the file is read back and compared, and
  removed again if that fails. `export --dpapi-file IN --to-key-file FILE` does the same for a DPAPI key file. The output
  carries a warning that the file holds the key in clear and must be kept offline (T59). Not built: the audit event
  recommended with O2 (audit is Part 4, not built).
- **DPAPI key file** (owner decision O3): `store --to-dpapi-file FILE [INPUT]`, `check --dpapi-file FILE [--db FILE]`
  and `DpapiKeyFile`, a `KeyProvider`. The file is the 8 bytes `DRIPDPA1` followed by the blob `CryptProtectData`
  returns for the 40-byte `DRIPKEY1` form of the key, made in **current-user scope**, with no UI allowed and with the
  fixed extra data `driply-vault dpapi key file v1` (not a secret: it only keeps programs that call DPAPI without it
  from decrypting the blob by accident). The file is created owner-only and never overwritten, and is decrypted again
  before `store` returns. What it protects against and what it does not: T58.
  - **Machine scope is not offered.** With `CRYPTPROTECT_LOCAL_MACHINE` every account on the machine, services
    included, can decrypt the blob, so only the file permissions would protect it: no better than a plain owner-only
    key file against other local users, and the machine key is recoverable from a copied disk with the registry hives.
    It would only help a key shared by several Windows accounts, which nothing in v1 needs. Recommended: leave it out
    (question for the owner below).
  - **Why our own `unsafe`.** No maintained, safe Rust wrapper for user-scope DPAPI was found: the crates on crates.io
    are small single-author projects, and `windows-dpapi` offers machine scope only. `src/dpapi/windows.rs` (about 100
    lines) calls `CryptProtectData`/`CryptUnprotectData` through Microsoft's `windows-sys` 0.61 (already used by
    `driply-storage`), with SAFETY comments; the decrypted buffer Windows returns is wiped before `LocalFree`. That
    module is the only place `unsafe` is allowed; the crate root now says `#![deny(unsafe_code)]` instead of
    `forbid`, and the `driply-vault` binary still forbids it.
- **`check --key-file FILE`**, and `check` now reports `owner_only` for key files and DPAPI key files, with a warning
  when other accounts may read the file.
- **A Linux CI job with a Secret Service** (owner decision O4): `vault-linux-keystore` installs gnome-keyring, starts
  it inside `dbus-run-session` unlocked with a throwaway password, and runs the vault tests with
  `DRIPLY_VAULT_REQUIRE_KEYSTORE=1`, which makes a missing keystore a failure instead of a skip. Not run yet (see the
  status at the end of this ADR).

**Crate choice.** On Windows and macOS, `keyring-core` 1.1 and its per-platform stores
(`windows-native-keyring-store` 1.1, `apple-native-keyring-store` 1.0) from the open-source-cooperative `keyring-rs`
project, which split into these crates in version 4 (current: `keyring` 4.2, released in 2026). On Linux and FreeBSD,
`secret-service` 6.0 directly (about 100 lines in `keystore.rs`): keyring-rs's Secret Service adapter
(`zbus-secret-service-keyring-store` 1.0.1) is still built on zbus 5, whose sub-crates `zvariant`, `zvariant_derive`
and `zbus_names` were declared unmaintained by RustSec in October 2026 (RUSTSEC-2026-0370 to 0372: merged into zbus 6),
which fails the CI `cargo audit --deny warnings` job. `secret-service` 6 is on zbus 6. The `libdbus` adapter was not
used because it links a C library. The keystore OS calls and their `unsafe` live in those crates (the DPAPI key file,
added 16 December 2026, has its own small `unsafe` module, see above). None needs a C compiler (OpenSSL is avoided with the `crypto-rust` feature), so the redb-only
build still has no C code. Cost: about 150 extra crates in the Linux build (zbus and its async runtime).

**Not built in Part 1, on purpose:** a separate DPAPI-protected key file and export (both added 16 December 2026, above, after
owner decisions O2 and O3); TPM, systemd-creds, cloud KMS or HSM providers (each is a new `KeyProvider`; none needed for
v1).

## Part 2, design: rotating the data key

### Why

`rekey` changes who can open a file from now on, but anyone who kept the old KEK and an old copy of the header still
has the DEK, which never changes (T24). Today the only remedy is `backup_with` into a new file (new DEK) and destroying
the old file: it needs downtime and twice the disk space, and in the server every replica would need it.

### Format change (format v2, under ADR 0004)

1. **Key table in the header.** The encryption header (reserved storage key `0x00 "driply-encryption"`) becomes a list
   of wrapped data keys, each with a 32-bit **key ID** and a state: `active` (seals new writes; exactly one),
   `retiring` (opens old values; being re-sealed away) or nothing (destroyed). The KEK wraps each entry as today; the
   header's authenticated data covers the whole table, so an entry cannot be dropped, reordered or swapped silently.
2. **Key ID in every sealed value.** Sealed value v2: `[version 2][key ID, 4 bytes][nonce 24][ciphertext][tag 16]`,
   45 bytes of overhead instead of 41. The key ID is part of the authenticated data
   (`driply/v2/value:` + key ID + storage key), so changing it in the file makes the value fail to open rather than be
   opened with the wrong key.
3. **Old values stay valid.** A version-1 sealed value means key ID 0, the original data key. So the migration step
   from format 1 to 2 rewrites **only the header** (one small transaction, as ADR 0004 requires), not every value.
4. **Rotation progress record** under a second reserved key, `0x00 "driply-rotation"`: from-ID, to-ID, a cursor (the
   last storage key done), counts, start time. It is sealed under the new key, so it is authenticated.
5. Logical size and quota do not change (they count plaintext, ADR 0003).

**Migration (ADR 0004).** `FORMAT_VERSION` goes from 1 to 2 with one step, "key table". Plaintext databases get a
no-op step and only the version bump. An older build opening a v2 file refuses it ("written by a newer version"), which
is required: it could not read v2 sealed values. New golden fixtures for v2, encrypted and plaintext; the
`v1-*.drip` fixtures stay frozen and must open with migration enabled and read back exactly. One wrinkle: migration
steps run on decrypted values through `KvWrite`, which refuses reserved keys, so the step needs a narrow hook into
the encryption layer (`driply-storage`) to rewrite the header in the same transaction. That is a `driply-core` and
`driply-storage` change, owned by those crates' owners; not built here.

### Rotation procedure (restartable)

1. **Start** (one transaction): generate DEK *n+1*, wrap it with the current KEK, mark it `active`, mark the old one
   `retiring`, write the progress record with an empty cursor. From this commit on, every new write is sealed with
   *n+1*. Reads open either.
2. **Re-seal in batches.** Repeatedly, in one write transaction: scan forward from the cursor at the storage layer
   (below collections, indexes, events, checkpoints: everything that is sealed, including future index entries), take
   up to N values or M bytes (to be measured, start with 1,000 / 4 MiB), re-seal each value whose key ID is not the
   active one, and advance the cursor **in the same transaction**. A crash loses at most the batch in flight; the
   engine's atomic commit means the cursor never claims work that is not on disk. A value written by a user after
   step 1 already has the new ID and is skipped. Because the database has a single writer, a batch cannot race a user
   write; it delays writers by one batch.
3. **Finish.** When the cursor reaches the end: a verification scan (read-only snapshot) confirms no value has the old
   ID; then one transaction removes the old wrapped key from the table and deletes the progress record. Only now is
   the old DEK gone from the file.
4. **Restart.** On open, a progress record means a rotation is in progress; the database works normally and the
   rotation continues when asked. Starting a second rotation while one is running is refused.

"In the background" means: core stays synchronous (DRIP-001) and offers `rotation_step(max)`; the CLI command
(`driply rotate`) and the server's task call it in a loop with pauses. Embedded applications choose when.

### What rotation does not fix

- **Old pages.** Engines keep superseded pages (redb free space, SQLite free list and WAL, LMDB free list). Ciphertext
  under the old DEK may stay in the file until overwritten; someone with the old DEK and a raw copy of the file *after*
  rotation could recover some old values. Full revocation needs a compaction (or a `backup_with` copy) after rotation.
- **Backups and replicas made before rotation** keep the old DEK forever.
- **Restoring an old header** (rollback by someone who can write the file) brings an old key back; that is T23.

**Alternative kept available:** offline rotation with `backup_with` (exists today, needs no format change). Recommended
for v1 if format v2 is not ready; online rotation is the target.

## Part 3, design: scoped agent identities

The starting point is DRIP-016's own assumption: **the embedded host process is trusted.** Anything in the process holds
the key and can open the file directly. So:

- **Embedded:** an "agent identity" is a label for attribution and a guard against mistakes (a handle that refuses
  collections outside its scope), **not a security boundary.** It must not be described to customers as one.
- **Server (ADR 0005, decision 6):** the identity is an **agent-scoped server token**: limited to named agent IDs,
  lease and finish tasks, write its own checkpoints, read what its scope allows, default deny. Enforced by the server
  before the database is touched. This is where identities mean something.
- **Agents never hold database keys.** An agent authenticates to the server with its token; the server holds the KEK
  (Part 4). Giving an agent a KEK or DEK would give it the whole workspace, whatever its token says.
- **Not proposed for v1: per-scope data keys** (a DEK per collection or per agent, so that a stolen agent key opens only
  its scope). The v2 key table could hold them, but it multiplies keys to rotate and audit, and only helps if agents run
  in separate processes that hold only their own keys. Revisit if an embedded multi-tenant use case needs it.

## Part 4, design: audited key access, and the server's key file

### Audit

Every vault operation emits an event: time, OS user, process ID and executable, provider and key name, operation
(`store`, `load`, `remove`, `rekey`, `rotation start/step/finish`), outcome. Never key material, never a value.

- **Embedded:** a small `AuditSink` trait in `driply-vault`, with a JSON-lines file sink created owner-only (T31) and
  **hash-chained with the same scheme as the server's audit stream** (ADR 0005, decision 10), so one verifier checks
  both. Off by default for the library, on for the `driply-vault` command.
- **Server:** key events go into the hash-chained audit stream in the system database: key file loaded at start (its
  path, file ID and a key fingerprint: an HMAC of a fixed label under the key, never a plain hash of the key), each
  workspace unlocked, rekeys, rotation progress, failed unlocks.
- **Limits, stated plainly:** a hash chain detects edits inside the chain, not truncation or a full rewrite by someone
  with the same account (T56); it needs an anchor outside the machine (periodic export of the head hash). **Reads of the
  OS keystore by other programs of the same user are invisible to Driply**; only the OS can audit them (Windows can log
  Credential Manager reads, event 5379, when auditing is enabled; the Secret Service and Keychain offer nothing
  comparable).

### How this connects to the server's key file (ADR 0005, decision 7)

The owner chose **a key file with owner-only permissions** for the server. That stays the default, for good reasons: a
Linux server usually has no Secret Service (verified: the error path), and a service account on Windows has a
Credential Manager of its own that operators rarely manage. Vault fits around it:

1. **The server key file is a `KeyFile` provider.** The server takes a `Box<dyn KeyProvider>`, so an operator on Windows
   can choose `KeystoreKey` under the service account, and later KMS or TPM providers fit without server changes.
2. **The server key is a KEK only.** Each workspace keeps its own DEK (server plan), wrapped by the server KEK.
3. **KEK rotation on the server** = `rekey` of every workspace: fast, no values rewritten. To roll it without downtime,
   the key file format gains key IDs (`driply-kek v1`, lines of `<id> <64 hex>`); a workspace header records which KEK ID
   wraps it; the server loads all IDs, rekeys workspaces to the newest one at its own pace, and the old line is deleted
   when none uses it. Needs the same header field as Part 2.
4. **DEK rotation on the server** = Part 2, per workspace and per replica. **Open question:** whether replicas share a
   workspace's DEK. Commands are replicated logically, so each replica could have its own DEK and rotate alone; Raft
   snapshots shipped as files would then need re-sealing on install. Per-replica DEKs are proposed (a stolen replica
   file reveals nothing about another replica's key), pending the server design.

## Owner decisions

All four are decided.

- **O1. Online rotation (format v2) or offline only (`backup_with`) for v1?** **Decided 15 December 2026: offline only
  for v1.** `rekey` replaces the KEK; `backup_with` into a new file replaces the DEK. Format v2 (Part 2 of this ADR)
  waits until the server needs rolling rotation.
- **O2. Backup of a keystore key.** `store --generate` creates a key that exists only in the keystore; losing the OS
  profile loses the data (T51). **Decided 15 December 2026: add `export`.** Built 16 December 2026 as `driply-vault
  export NAME --to-key-file FILE` (owner-only, never overwrites, key never printed, a warning to keep the file
  offline). The audit event recommended with it is not built: audit (Part 4) is not built.
- **O3. Windows: is Credential Manager enough, or is a DPAPI-protected key file also wanted?** **Decided 16 December
  2026: add a DPAPI key file as an extra source.** Built 16 December 2026, current-user scope only (`store
  --to-dpapi-file`, `check --dpapi-file`, `DpapiKeyFile`).
- **O4. macOS and Linux keystore tests skip in CI when no keystore works.** **Decided 16 December 2026: run the round
  trip in Linux CI with a Secret Service rather than skipping.** Built as the `vault-linux-keystore` job. macOS still
  skips when its keychain is unusable.

### Still open for the owner

- **O5. DPAPI machine scope.** Not built; recommended to stay out of v1 (reasons above). Say if a key shared by several
  Windows accounts on one machine is needed.
- **O6. The CI job is not yet proven.** Installing gnome-keyring in the local WSL Ubuntu (to run the same commands before
  CI) needs root there and was not done without the owner's approval; only the no-keystore half was run in WSL. The
  first CI run, or an approved local install, settles it.

## Questions for the independent reviewer (T27)

1. The keystore holds the KEK itself (32 random bytes) and it is used directly as the wrapping key, with no derivation
   step. The same KEK may wrap the DEKs of several databases. Should the KEK go through HKDF with a per-database
   context (file ID, salt) first?
2. Is XChaCha20-Poly1305 an acceptable key-wrapping construction for a 32-byte DEK with a random 192-bit nonce, compared
   with AES-KW or a deterministic SIV mode?
3. Rotation: is binding the key ID into the authenticated data enough to stop a value being opened under the wrong key
   or downgraded to a retired one? Should opening a value whose key ID is not in the table be `corruption` or
   `unauthorized`?
4. Rotation: is it safe to keep the retiring key until a verification scan completes, and is there any way to get a
   value re-sealed under an attacker-chosen key through the cursor or progress record?
5. Header rollback (restoring an older key table) brings back a destroyed key. Is a monotonic counter outside the file
   (keystore, server system database) worth it, given T23 is otherwise accepted?
6. The audit fingerprint of a key is HMAC(key, fixed label). Is that safe to log, and is a hash chain with an external
   head anchor the right design, or should entries be MACed with a separate audit key?
7. Secret Service transport uses the `dh-ietf1024-sha256-aes128-cbc-pkcs7` session the `secret-service` crate negotiates. Is a
   1024-bit DH group acceptable for a local D-Bus hop, or should the plain session be treated as the real level?
8. Memory: keys are zeroized on drop but not locked into RAM (no `mlock`/`VirtualLock`) and copies inside the OS keystore
   APIs are outside our control. Is that acceptable for v1?
9. Per-replica DEKs versus a shared DEK per workspace across a Raft group (Part 4, point 4).
