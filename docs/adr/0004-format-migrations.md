# ADR 0004: Format migrations

Status: **Proposed, implemented as an experimental API** (13 December 2026). No migration exists yet: the on-disk format is
still version 1 and nothing in this ADR changes it.
Spec: DRIP-002 (format versioning), DRIP-010 (format freeze)
Related: ADR 0003 (encryption), `crates/driply-core/tests/golden*.rs`

## Decision

The catalog records the format in `meta/format_version`. A future format v2 is introduced by appending one step to an
ordered list; the framework below runs it. Today the list is empty and `FORMAT_VERSION` is 1.

- **Steps.** A `MigrationStep { from, name, apply }` upgrades a file from `from` to `from + 1`. A `MigrationPlan` is the
  contiguous list of steps from the oldest supported version to the one this build writes; the constructor rejects gaps,
  duplicates and out-of-order steps. Adding a version means appending a step and raising `FORMAT_VERSION`; a unit test
  keeps the two in agreement.
- **One transaction per step.** A step runs in its own write transaction, and the framework bumps `format_version` in
  that same transaction. If the step fails, or the process dies before the commit, the engine's own atomic commit
  leaves the file at the old version, byte-for-byte the logical content it had. A step must not write `format_version`
  itself (the framework refuses a step that does). Between steps the file is a valid file of the intermediate version, so
  a crash during a multi-step migration resumes from there on the next opt-in open.
- **Newer than this build:** refused with `invalid_input` ("written by a newer version"). The file is not written.
- **Older than this build:** refused with `invalid_input` by default, with a message saying how to opt in. With
  `MigrationPolicy::Migrate` the plan runs. A version older than the plan's oldest step is refused ("no migration path").
- **Nothing is written before the refusal decisions.** Version, workspace and unfinished-migration checks all happen on
  a read snapshot first, so a refused open, including a wrong workspace, never mutates the file.
- **Backup first (optional, recommended).** `Db::open_migrating` takes `backup_to: Option<PathBuf>`. If a migration is
  needed, a logical copy (`Db::backup`, same encryption) is written there before any step runs; if the backup fails, the
  migration does not start. A backup path that already exists is an error.
- **Already current:** opening a current file runs no step and writes nothing, whatever the policy.
- **Encryption.** Steps see decrypted keys and values through the same `KvWrite` the rest of core uses, so they work the
  same on encrypted and plaintext files. A migration needs the key like any open.
- **Existing `Db::open` / `Db::with_backend` are unchanged** in behaviour: they use `MigrationPlan::current()` with
  `MigrationPolicy::Refuse`.

## Experimental

`MigrationStep`, `MigrationPlan`, `MigrationPolicy`, `Db::open_migrating` and `Db::with_backend_migrating` are
**experimental** and may change before the first real migration ships. `with_backend_migrating` accepts any plan so tests
can use a fake one; applications should use `open_migrating` with `MigrationPlan::current()`.

## What is not covered

- No real migration has been written, so no step has run against real v1 data other than test-only fake steps.
- Crash safety is as good as each engine's atomic commit (see the power-loss findings for redb); the tests inject
  failures at the storage trait (failed put, failed commit, commit that landed but was not acknowledged), not a real
  kill of the process. Torn and lost writes at power loss are simulated for redb only
  (`tests/migration_power_loss.rs`, threat model T30): no violation at any failure point of a four-step fake plan.
- The backup is logical (key-value copy), not a byte copy of the file, and is not verified after writing.
- Migrations that rewrite the whole database in one transaction hold the single writer for as long as they take and are
  bounded by backend transaction limits; a step for a very large file may need to be written in batches. Not designed here.
- No downgrade path. A file migrated to v2 cannot be opened by a v1 build; the backup is the way back.
- The CLI does not expose migration yet.
