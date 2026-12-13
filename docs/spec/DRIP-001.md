# DRIP-001 — System architecture

## Boundaries
Driply owns durable records, indexes, memory, state, events and query execution. PromptX owns orchestration and external actions; Grephi owns crawling, extraction and ranking policy. No LLM or network required by embedded core.

```text
Rust/Python/TS SDK | DriplyQL | optional SQL/MCP
                  ↓
Typed logical plan / direct native operations
                  ↓
Memory | State | Streams | Search (optional)
                  ↓
Transactions | Catalog | Storage adapter
                  ↓
RAM cache / persistent SSD / optional archive
```

## Rust workspace
- driply-types: IDs, errors, schema and encoding contracts.
- driply-storage: transactional backend interface and adapters.
- driply-core: catalog, transactions, records, events.
- driply-memory: memory and checkpoints.
- driply-ql: parser, type checking, bounded execution.
- driply-search: optional full-text and vector adapters.
- driply-server: optional authenticated network service.
- driply-bench: repeatable benchmarks; not linked into runtime.

Dependency direction is toward core; core never imports search, server or inference. Synchronous native API first. Async wrappers belong at service boundaries. Compile-time features remove unused modules. Prefer safe Rust; isolate and audit any unsafe mapping or FFI.

## API sketch
`open(path, options) -> Result<Db>`; `read() -> ReadTxn`; `write() -> WriteTxn`; `get`, `scan`, `put`, `delete`, `commit`; `checkpoint(agent, expected_version, payload)`; `append(stream, event_id, payload)`.

Errors distinguish conflict, invalid input, unauthorized, exhausted quota, corruption and I/O. No unbounded queues. Cancellation and deadlines for expensive queries.

## Acceptance
Core builds without network, model or search dependencies; opens and reopens a persistent database; feature matrix tested in CI. Choose backend after DRIP-009. Custom storage requires evidence of material improvement and a separate reliability review.

## Mobile portability requirement
Native Android/iOS ARM64 builds and platform-neutral storage contracts are required from P0; see DRIP-011. Add driply-ffi as an optional ABI boundary, with Flutter bindings outside core.

## v1.2 extensions
DRIP-012–018 define optional compatibility, sync, compression, adaptive optimization, Vault, Studio and migration. None may become mandatory core dependencies. The alpha uses SQLite as a reference backend, not a final engine selection.
