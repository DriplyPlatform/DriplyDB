# DRIP-002 — Storage and file format

## Initial implementation
Benchmark redb, LMDB and SQLite with identical durability. Select one backend for release; adapters are research tools, not a promise of interchangeable files. Use backend-native transactional pages and recovery, not a second WAL. `.drip` identifies a workspace database; sidecar indexes and backend lock files may exist.

Logical key encoding: namespace tag, workspace ID, collection ID, record ID. Fixed-width numeric ordering uses big-endian encoding. Variable-length fields use unambiguous length prefixes or escaped delimiters. Versioned values contain schema version, record version and payload. Catalog stores format version, backend ID, feature flags and migration state. Reject unknown incompatible versions.

## Memory and I/O
Use backend-supported borrowed reads tied to transaction lifetime. Never expose a pointer after snapshot close. Bound application caches; report mapped virtual bytes separately from resident bytes. Sequential event keys and batch writes reduce random I/O. No mandatory compression for small hot records. Large blobs use optional content-addressed storage with transactional references and deferred garbage collection.

## Future native format (research only)
Evaluate 4/16 KiB pages, copy-on-write B+tree, dual checksummed superblocks, generation IDs and free-page reclamation after oldest reader. Commit ordering: write new pages, synchronize, publish root, synchronize, acknowledge. Validate torn writes, filesystem semantics and power-loss behavior before adoption. Do not combine this with an unproven custom WAL.

## Acceptance
Golden fixtures reopen across supported releases; migration is restartable; backup is snapshot-consistent; corrupt input returns an error rather than panic; quota and disk-full tests preserve committed state. Document filesystem support and backend-specific limitations.
