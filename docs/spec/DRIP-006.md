# DRIP-006 — Search and Grephi

Grephi owns crawling, parsing, canonical URLs, ranking policy and answers. Driply owns authoritative documents, metadata, crawl checkpoints and retrieval primitives. Start with optional Tantivy (lexical) and USearch (vector); validate dependency footprint and licenses. Graph adjacency indexes support bounded traversals.

Document schema: doc_id, workspace, canonical_uri, content_hash, revision, language, ACL, text_ref, fetched_at. Chunk records include doc revision, offsets, embedding model and dimensions. Deduplicate content without collapsing distinct ACLs or source identities.

Index consistency: authoritative transaction writes document plus outbox event. Index worker applies idempotent upsert/delete by revision, commits index and records watermark. Rebuild from snapshot plus replay. Query results checked against authoritative revision and current ACL before disclosure; oversample or use filter-aware retrieval. Report index lag; never silently return revoked content.

Ranking: BM25 and vector similarity combined by reciprocal rank fusion initially; optional freshness and authority policy in Grephi. Compare exact vector search with ANN at matched recall. Quantization optional; measure quality and memory.

Milestones: 100k then 1M documents on one machine; record indexing throughput, bytes/document, p99 query latency and recall@10. Distributed search only after local validation. Grephi retains its own release cycle and adapter interface.
