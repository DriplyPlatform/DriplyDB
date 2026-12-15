# ADR 0011: Change feed, restore detection and long-lived read snapshots

Status: **Proposed, implemented** (16 December 2026). Implementer's proposal; not reviewed.
Spec: DRIP-003 (transactions, "surfacing of long-running readers"), DRIP-006 (search), server S1 (core changes C1, C2)
Related: ADR 0003 (encryption), ADR 0004 (migrations), ADR 0006 (feature flags), ADR 0008 (search, "hooks needed later"),
`docs/server-design.md` sections 3 and 12–14, threat model T70–T74

## Why

Two consumers need to follow what changes in a database:

- **Search** (ADR 0008) only sees documents written through its own `put_document`, which appends to a private outbox
  stream. Records written any other way (memory records, plain puts, the CLI, the import tool) are invisible to it, and
  it cannot tell that the database was put back to an older copy (threat model T41, gap 4).
- **The server** (S1) needs read snapshots that outlive one function call and move between threads (C1), consistent
  copies made from such a snapshot without stopping writers (C2), and a way to stream changes.

## Decision

### 1. Change feed

- **Off by default; turned on per database** with `Db::enable_change_feed(retention)`. From then on every write
  transaction that changed something gets the next **commit sequence number** (1, 2, 3, … with no gaps), and writes,
  inside the same engine transaction as the data, one commit header and one entry per change. So the log is exactly as
  atomic and durable as the data, on redb, SQLite and LMDB, encrypted or not: there is no second write to get out of
  step. A transaction that changed nothing (only reads, or only failed operations) gets no number.
- **What an entry says:** the kind of change, the collection or stream name, the record id, event id, consumer, agent
  or task, and a number (record version, event sequence number, offset). Kinds: record put, record deleted, event
  appended, events trimmed, stream consumer moved, checkpoint, task. Secondary index entries and index definitions are
  not in the feed: they are derived from records.
- **Values are referenced, not copied.** A consumer reads the value from the database. Reasons:
  1. Copying would roughly double every write and the file size for as long as entries are kept, and count against
     the storage quota in a way users would not expect.
  2. A deleted value would survive in the log until it is trimmed. With references, only the id of a deleted record
     survives (inside the encrypted value; see T71). Copying would undo "delete" for retention's length.
  3. Both known consumers want the **current** state, not every intermediate value: a search index and a snapshot
     shipper replace what they had. Reading the value later gives a newer value, never a wrong one, and the newer change
     is also in the feed.
  4. A consistent cut is still possible: open a `Snapshot`, read the feed from it, and read the values from the same
     snapshot. Everything then reflects one commit, the snapshot's head.

  The cost: a consumer cannot recover an intermediate value that was overwritten before it read it. A future consumer
  that needs every value (an audit trail) should use an event stream, which already stores values.
- **Within one transaction**, later changes to the same record, consumer offset, checkpoint or task replace the earlier
  entry in its place (a value is read later anyway). Appends and trims are all kept.
- **Record versions restart at 1 after a delete**, so `(collection, id, version)` can repeat over time. The commit
  sequence number never repeats; a consumer that needs a revision that never repeats (search's T41 check) should use it.
- **Acknowledgements and trimming do not create commits.** Otherwise a consumer acknowledging would itself write new
  feed entries and never catch up.

### 2. Positions and restore detection

A `FeedPosition` is **(database id, commit sequence number, commit token)**:

- The **database id** is 16 random bytes stored when the feed is first enabled. A copy (by `backup` or by copying the
  file) keeps it: it names a history, not a file.
- The **commit token** is 8 random bytes stored in the header of each commit.

Every read checks the caller's position against the database: same id, sequence number not beyond the newest commit,
and the token stored for that commit equal to the one in the position. Outcomes:

| Situation | What the consumer gets |
|---|---|
| Position belongs to this history | `FeedBatch::Changes` (the commits after it) |
| Different database | `Diverged` |
| Database restored from an older copy, or commits lost (e.g. `NoSync` and a crash), **not written since** | `Diverged` (position beyond the newest commit) |
| Same, **and written again** past the consumer's sequence number | `Diverged` (token differs at that sequence number) |
| Position older than the oldest commit kept | `FellBehind` |

In each `Diverged` or `FellBehind` case the consumer rebuilds from a snapshot and continues from that snapshot's
position. A consumer whose position is at or before the point the copy was taken stays valid after a restore, because
that part of the history is identical (tested).

**Why not a single "generation" counter**, as first asked: a database cannot know that it was restored. A copy of
the file carries the same counter as the original had at that moment, so a counter bumped "on restore" is never bumped
when the restore is a file copy, a VM snapshot or a filesystem rollback. A random token per commit needs no
cooperation: whatever put the file back, the first new commit at an already used sequence number gets a different
token. Chance of a false "same history": 1 in 2^64 per check. The database id plays the part of the epoch for "a
different database". Cost: one call to the operating system's random source per commit (measured below).

### 3. Retention

`FeedRetention { keep_commits, max_commits }`, default 10,000 and 1,000,000 (an owner decision, below).

- At least `keep_commits` of the newest commits are kept, so readers that are not registered have a window.
- **Registered consumers** (`WriteTxn::feed_register(name, position)`, `feed_ack`, `feed_unregister`) are stored in the
  database. Nothing after a registered consumer's acknowledged position is trimmed.
- If keeping a lagging consumer's changes would exceed `max_commits`, the oldest commits are dropped anyway and that
  consumer is **marked as fallen behind** (`FeedConsumer::fell_behind`); its reads return `FellBehind` and its
  acknowledgements are refused until it registers again. `max_commits: None` never drops unacknowledged changes; the log
  then grows for as long as a consumer lags.
- Trimming is done by later commits in bounded steps (it starts once 64 commits beyond `keep_commits` have piled up,
  and deletes at most about 4,096 log keys per commit; a commit is never split), or all at once by
  `Db::trim_change_feed`. The log is bounded by commit count, not bytes; one commit's size is bounded by what one
  transaction can write.
- The commit at a consumer's acknowledged position may itself be trimmed: the token of the last trimmed commit is kept
  so that position can still be checked.
- The log does not count against the storage quota (`quota_bytes`).

### 4. Format: a feature flag, not format version 2

The feed adds three key namespaces (tags `0x40` commit header, `0x41` entry, `0x42` registered consumer) and two
catalog entries (`meta/feed`, `meta/database_id`). No existing key or value changes. As with indexes (ADR 0006), the
danger is an older build writing to the file without logging, which would make the feed silently wrong. So enabling
the feed sets **feature flag bit 1**, and every build that does not know the bit refuses the file ("unknown feature
flags"); this has been the behaviour of every 0.2.0-alpha build.

Why a flag instead of format v2 with a migration (ADR 0004):

- A database that never enables the feed stays byte-for-byte a v1 file. A new file is created exactly as before (no
  database id is written at creation; one is written when the feed is first enabled). The v1 golden fixtures are
  untouched, still open, and take the feed and give it back (`a_v1_fixture_takes_the_feed_and_gives_it_back`).
- With a version bump every existing file would need an opt-in migration before any tool could open it, for a
  feature most embedded users do not use. Writes without the feed pay nothing (one read of the flags per write
  transaction, which indexes already do).
- `Db::disable_change_feed` clears the bit and deletes the log in batches, which makes the file readable by older
  builds again. If interrupted, calling it again (or enabling) finishes the clean-up.
- The stored forms are frozen by a test with hand-written bytes (`feed::tests::stored_forms_are_frozen`).

Trade-off accepted: the feed must be enabled before it is relied on, and changes made before that are not in it. A
consumer starts the usual way anyway: open a snapshot, build from its contents, register at its position, follow the
feed. A golden fixture with the feed enabled was not added; the frozen-bytes test plays that part. No power-loss test
in the style of `migration_power_loss.rs` was written because no migration exists (see "What is not covered").

### 5. Long-lived read snapshots

`Db::snapshot(label, ttl) -> Snapshot`. A `Snapshot` does not borrow the `Db`; it is `Clone + Send + Sync` and
implements `Read`, so records, streams, state, indexes and the feed can all be read from it.

- **Bounded lifetime.** `ttl` may not exceed `Options::max_snapshot_ttl` (default 10 minutes). After the deadline every
  read fails with `Cancelled` ("snapshot N (label) is closed: expired after …"). The engine's view is released the next
  time the snapshot is touched or anyone opens a snapshot or a write transaction; `Snapshot::close` releases it at once
  for all clones.
- **Bounded number.** At most `Options::max_snapshots` (default 64) per `Db`; more is `QuotaExhausted`.
- **Closing the database closes its snapshots.** Required: LMDB waits for its readers when the environment closes,
  and Windows does not let a file in use be opened again.
- **Reporting.** `Db::readers()` lists every open snapshot and ordinary read transaction, oldest first, with age and
  time left. This is the "surfacing of long-running readers" of DRIP-003. Ordinary `ReadTxn`s are listed too; tracking
  them costs one short lock on open and close.
- **One read at a time per snapshot.** The engine handle sits behind a mutex (SQLite connections and LMDB read
  transactions cannot be used by two threads at once). Threads that want parallel reads open their own snapshots.
- **Backup from a snapshot** (`Snapshot::backup`, C2): a consistent copy while writers continue.
- Time is the process's monotonic clock: the one place core reads a clock itself. A snapshot's deadline limits
  resources and never changes what is stored, so reproducibility of data operations is not affected.

`driply-storage` gained `Backend::snapshot() -> OwnedRead` (`Box<dyn KvRead + Send + 'static>`), implemented by all
three engines and the encryption layer; the default implementation refuses, so adapters written elsewhere still build.

**Cost of holding one open**, by engine (measured numbers below):

| Engine | What a held snapshot keeps | What grows | Failure if held too long |
|---|---|---|---|
| redb | Every page that was current when it opened and has been replaced since (copy-on-write) | The file | Disk space |
| SQLite (WAL) | The write-ahead log cannot be checkpointed past its read mark; one pooled connection is held | The `-wal` file, and reads slow down as the WAL grows | Disk space; slower reads |
| LMDB | No page freed after it opened can be reused; one of 1,024 reader slots | Used pages inside the fixed-size map | `QuotaExhausted` (map full) for every writer once the map is used up |

MEASUREMENTS

## What is not covered

- **No real power-loss test of the feed.** Atomicity rests on the engines' own commits, which the existing power-loss
  tests cover (redb simulated torn writes, SQLite with its VFS). The new tests kill a real process at random moments on
  all three engines, plaintext and encrypted, and check the feed against an uninterrupted run; that is not a power cut.
- **Retention bounds commits, not bytes.** A consumer that lags with `max_commits: None` grows the log without limit.
- **The feed does not include** secondary index definitions or entries, catalog creation (collections and streams
  appear with their first write), migrations (a migration step writes below `WriteTxn`), or anything written directly
  through `driply-storage`.
- **Two processes on one SQLite file**: each write transaction reads the feature flag, so a second process that enables
  the feed is seen by the first at its next transaction. Not tested with two processes.
- **Snapshots are listed per `Db` handle**, not across processes; an LMDB reader slot held by a crashed process is
  LMDB's own business (it reclaims stale slots of dead processes).
- **Restore detection needs the consumer's own position.** The database alone cannot tell it was rolled back. A
  consumer that keeps its position inside the same database (a registered consumer only) is rolled back together with
  the data and sees nothing wrong, which is correct for it.
- macOS and Linux: not run in this branch (Windows 11 only, like the rest of the round).

## Decisions for the owner

1. **Feature flag instead of format v2** (as for indexes): accept, or ask for a version bump with a migration.
2. **Default retention:** keep 10,000 commits; drop a consumer that is more than 1,000,000 commits behind (marked as
   fallen behind, must rebuild). Alternatives: never drop (`None`), or a smaller maximum.
3. **Default snapshot limits:** 64 open snapshots per handle, 10 minutes at most.
4. **Values referenced, not copied** (reasons above): accept, or ask for an option to copy values for consumers that need
   every intermediate value.
