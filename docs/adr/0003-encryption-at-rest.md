# ADR 0003: Encryption at rest

Status: **The requirement is accepted** (12 December 2026: "encrypt at rest in v1"). **The design below is a proposal
made by the implementer and has not been reviewed by a cryptographer.** See "Before this is relied on".
Spec: DRIP-008 (security and reliability), DRIP-016
Related: ADR 0001 (backends), docs/threat-model.md (T15, T17)

## Decision

Values stored in a Driply database are encrypted before they reach the storage engine, using an authenticated
cipher, with keys supplied by the application. It is a layer over the `Backend` trait, so redb, SQLite and LMDB all get
it from the same code, and none of those engines ever sees a plaintext value.

Encryption is a property of a database file, chosen when the file is created:

- Opening with a key creates a new database encrypted.
- Opening an existing encrypted database needs the key. Without it, or with the wrong one, the open fails with
  `unauthorized` and nothing is read or changed.
- A key supplied for an existing **plaintext** database is refused (`invalid_input`), never silently ignored, so nobody
  believes a database is protected when it is not.
- A plaintext database becomes an encrypted copy with `Db::backup_with` (CLI: `backup DEST --to-key-file ...`). There is
  no in-place conversion.

## Design

**Algorithm.** XChaCha20-Poly1305 (RustCrypto `chacha20poly1305`, pure Rust). Chosen over AES-GCM because a 192-bit
random nonce per value is safe without tracking counters (AES-GCM's 96-bit random nonces have a collision limit that a
long-lived database could approach), it needs no hardware AES for good speed and constant-time behaviour, and it keeps
the redb-only build free of C code (ADR 0002). If a deployment needs a FIPS-validated algorithm, this choice must be
revisited.

**Two-level keys.**
- A random 256-bit **data key** is generated when the database is created and seals every value.
- It is stored in the file **wrapped** (encrypted) by a **key-encryption key** that comes from the application: either a
  32-byte key (for example from an OS keystore), or a passphrase stretched with Argon2id (default 64 MiB, 3 iterations,
  1 lane; the parameters are recorded in the file).
- Changing the key re-wraps the data key (`Db::rekey`): instant at any size, no value is rewritten.

**Sealed value.** `[version 1 byte][nonce 24 bytes][ciphertext][tag 16 bytes]`. 41 bytes of overhead per value. The
authenticated data is the string `driply/v1/value:` plus the value's storage key, so a ciphertext copied under a
different key fails to open.

**Header.** Stored unencrypted under the reserved storage key `0x00 "driply-encryption"`, 109 bytes: magic and version,
key-derivation id and parameters, a random salt, a random nonce, and the wrapped data key. Everything before the
wrapped key is authenticated by it, so changing the derivation parameters is detected. Keys starting with `0x00` are
reserved: the layer rejects writes to them and never returns the header in a scan.

**Key handling.** Keys and passphrases are held in zeroizing buffers, never printed (`Debug` shows `Secret(***)`), and
read by the CLI from a key file or an environment variable, never from the command line. A header that asks for absurd
key-derivation costs is refused before any work is done.

## What is protected, and what is not

Protected: the content of every stored value: record bodies, event payloads, agent checkpoints, task payloads, intent
and outcome, catalog metadata. Verified by searching every byte of every file (including SQLite's write-ahead log)
after writing a known secret into each kind of state, with the same writes to a plaintext database as a control.

**Not protected. This is the main limitation of the design:**

| Visible to anyone who can read the file | Why |
|---|---|
| Record IDs, event IDs, agent and task names | They are the storage keys, which the engines must keep in order for range scans |
| Collection and stream names | They are stored as keys |
| Value sizes (to within the 41-byte overhead), number of records and events, which keys change when | Engines store lengths and structure |
| Key order and the growth pattern of the file | Same |
| That the database is encrypted, and how (algorithm, key-derivation parameters) | The header is unencrypted by necessity |

If record IDs themselves are sensitive (an email address, a patient number), they must not be used as IDs; use random
IDs and keep the mapping inside an encrypted value. Hiding names and IDs would need blinded keys, which cannot support
ordered scans, and is a different design.

Also not provided:
- **Freshness.** Someone who can write the file can replace a value with an older valid ciphertext for the same key, or
  delete entries, and the database will accept it. Authentication binds a value to its key, not to a version of the file.
- **Revocation.** `rekey` changes who can open the file from now on. It does not change the data key, so anyone who
  kept the old key and an old copy of the header can still read current data. To retire a key that may have leaked,
  make a copy with `backup_with`, which creates a new data key, and destroy the old file.
- **Protection of data in use.** Plaintext exists in process memory, in the OS page cache, in swap, and in crash dumps.
  Keys are zeroized on drop on a best-effort basis; copies made by the allocator or the OS are not tracked.
- **A hostile host process.** Anything running inside the process holds the key.
- **Side channels** (timing, cache, power) beyond what the RustCrypto implementations provide. Not assessed.

## Evidence

All on Windows x86_64, all three backends unless stated. Numbers are as of this change.

- Primitive: the published XChaCha20-Poly1305 test vector (draft-irtf-cfrg-xchacha, A.3.1) is a test, so a dependency
  upgrade that changed the cipher would fail the build rather than make old files unreadable.
- Every single-bit flip, and every truncation, of a sealed value is detected; every bit flip of the header is detected.
- A value moved to another key is rejected; one database's values do not open in another even with the same key.
- No secret, and no fragment of one, appears in any file for records, events, checkpoints and tasks, after writing and
  after closing. The same test run against a plaintext database finds the secret, so the search is known to work.
  (redb locks its file while open on Windows, so for redb the check runs after close only.)
- The visible-names limitation is itself a test, so it cannot quietly change.
- The entire acceptance suite (14 tests: compare-and-set, leases and fencing, streams, quota, backup, concurrency, corrupt
  files) runs a second time with encryption on, for each backend.
- Acknowledged commits survive killing the process on an encrypted database, on each backend.
- Mutation checks: storing values unencrypted fails 20+ tests; dropping the storage key from the authenticated data fails
  the moved-value tests.
- Logical size and quota accounting are identical with and without encryption.

## Cost

Measured with `driply-bench --encrypt` against the same run without it (release build, Windows x86_64, median of 3
runs, one process per run, raw files in `docs/bench/encryption-*`). Ratio is encrypted / plaintext.

| | redb | SQLite | LMDB |
|---|---|---|---|
| Point read in an open snapshot, 128 B values | 4.9 → 9.6 µs (1.9x) | 5.8 → 10.5 µs (1.8x) | 1.2 → 5.7 µs (4.8x) |
| Range scan per record, 128 B values | 0.59 → 2.65 µs (4.5x) | 0.53 → 2.62 µs (4.9x) | 0.34 → 2.33 µs (6.9x) |
| Point read in an open snapshot, 4 KiB values | 12.3 → 19.9 µs (1.6x) | 123 → 130 µs (1.06x) | 2.2 → 10.1 µs (4.6x) |
| Reads/s, 8 threads, 128 B values | 141k → 112k (0.80x) | 158k → 128k (0.81x) | 168k → 143k (0.86x) |
| Single-record commit p50 (durable) | 0.98x | 0.86x | 1.15x |
| Bulk load, 128 B values | 0.90x | 0.86x | 0.83x |
| Disk size / data size, 128 B values | 2.76 → 2.76 | 1.38 → 1.67 | 1.81 → 2.10 |
| Private memory | no material change | no material change | no material change |

Reading it:
- **Reads cost an extra 2 to 8 µs per value before the name cache (see below), almost independent of backend**, because decryption is added work on top of
  whatever the engine does. A fast engine therefore loses the most in relative terms: LMDB, which reads in about a
  microsecond, becomes 3 to 7 times slower per read, while SQLite, which was already slow, barely changes at 4 KiB.
  In absolute terms every backend ends up in the same 6 to 20 µs range.
- In isolation, sealing or opening a value takes about 1.9 µs at 16 B, 2.2 µs at 144 B and 5.5 µs at 4 KiB
  (`cargo test --release -p driply-storage crypto::speed -- --ignored --nocapture`), almost all of it in the cipher
  itself (the bare cipher call is 1.8, 2.0 and 5.2 µs). Our wrapping adds about 0.1 µs. This is the portable
  build with no CPU-specific instructions enabled; a build for a known CPU may be faster. Not tried.
- A record read costs two decryptions, not one. `Read::get` first looks up the collection name in the catalog
  (`lookup_name`, a 4-byte value that is also sealed) and then reads the record. Two opens at about 2.2 µs is about 4.5 µs,
  which matches the measured increase on all three backends (redb +4.7, SQLite +4.7, LMDB +4.5 µs at 128 B). This is read
  from the code and from the numbers agreeing; I did not count calls with a probe. The table above was measured
  before the fix described next.
- **Name cache (built, 12 December 2026).** The database remembers the ID of every collection and stream name it has
  found in a committed snapshot (never a missing name; the catalog only grows, so an entry cannot go stale). Re-measured
  in one session against plaintext, 128 B values, median of 3 (`docs/bench/encryption-namecache2-*`):

  | Added cost of a point read in an open snapshot | before cache | with cache |
  |---|---|---|
  | redb | +4.7 µs (1.95x) | +2.8 µs (1.60x) |
  | SQLite | +4.8 µs (1.82x) | +3.2 µs (1.65x) |
  | LMDB | +4.5 µs (4.75x) | +2.6 µs (3.62x) |

  The added cost falls by about 40%, to roughly one decryption, as predicted. Range scans do not use the cache and did not
  change (their differences between sessions, up to 2x for SQLite, show how noisy this machine is). Single-thread read
  throughput with encryption is now 0.86x (redb, SQLite) and 0.39x (LMDB) of plaintext. A first re-run was discarded because
  everything, including range scans, ran 2 to 5 times slower, which means something else was using the machine. Reads in a
  new snapshot gain less, since the first lookup of each name per database still decrypts once.
- With 8 reader threads, throughput falls 14 to 20% for small values, since reads were already limited by other things (see
  ADR 0001), and decryption runs in parallel.
- Writes and commits are dominated by the storage sync, not the cipher: within the noise.
- **Treat differences smaller than about 30% as noise.** Some ratios above 1 for writes (SQLite 4 KiB commit 0.31x, redb 4 KiB
  load 1.85x) are in the wrong direction for a cost and come from three runs on a machine with other work; they are not
  evidence that encryption speeds anything up.
- The disk size is unchanged for redb and 4 KiB values; SQLite and LMDB at 128 B grow 16 to 20% because 41 bytes are
  added to a roughly 150 byte pair.
- Not measured: Linux, mobile, and any CPU without hardware features for the cipher; 1-thread or cold-cache workloads beyond the
  above; the Argon2id unlock time (about 64 MiB of memory per open: paid once, when the database is opened).

## Before this is relied on

1. **An independent review of this design and the code in `driply-storage/src/crypto.rs`.** It was written and tested
   by the same party. It uses well-reviewed primitives, but composition errors are the usual way these systems fail.
2. ~~**A decision on the visible metadata**~~ **Decided 13 December 2026 by the owner: acceptable for v1.** Names, IDs, value sizes and counts stay visible; this is documented in T21 and must be stated to customers.
3. **A decision on key custody.** Today the application supplies the key. There is no OS keystore integration, no
   recovery path for a lost key (a lost key is lost data), and no multi-user key slots.
4. **Backups and exports.** `backup` keeps encryption by default; `--to-plaintext` produces an unencrypted copy on
   purpose. Any future export or import feature must decide this explicitly.
5. **Freshness** if rollback or tampering by someone with write access is in the threat model (it is not, today).
6. **Key-derivation parameters on small devices.** 64 MiB may be too much on a low-end phone; the parameters are in the
   file, so they can differ per database, but the default is untested on mobile hardware.
