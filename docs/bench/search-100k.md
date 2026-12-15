# Search: measurements at 100,000 documents

Taken on 15 December 2026 with `crates/driply-search/examples/search_bench.rs`, release build,
`driply-search` with all features (Tantivy 0.27.0, USearch 2.26.6). Raw output:
`search-100k-tantivy-usearch.json`, `search-100k-tantivy-exact.json`,
`search-100k-encrypted-tantivy-usearch.json`.

```
cargo build --release -p driply-search --all-features --example search_bench
target/release/examples/search_bench --docs 100000 --recall
target/release/examples/search_bench --docs 100000 --vector exact
target/release/examples/search_bench --docs 100000 --encrypted
```

## Read this first

- **One uncontrolled Windows 11 workstation (12 logical CPUs), and it was busy.** Several other compile and test jobs
  ran on the same machine during these runs. Each configuration was run once. Treat every number as a rough
  indication, not as a result to hold a release to. The clearest sign of the noise: the same database load step took
  43 s in the first run and 8 to 10 s in the other two.
- **The data is synthetic.** 100,000 documents of about 120 words drawn from a 50,000-word vocabulary with a
  realistic skew (few common words, many rare ones), two chunks per document, so 199,998 vectors of 384 dimensions.
  The vectors come from `HashEmbedder`, a stand-in that hashes words into a vector. It is not a language model.
- **The database uses durable commits** (the default). Queries are run on one thread, ask for the top 10, and
  include reading every result back from the database (the re-check). 1,000 queries per kind.

## Results

| | Tantivy + USearch, plaintext | Tantivy + exact vectors, plaintext | Tantivy + USearch, encrypted database (sealed index, held in memory) |
|---|---|---|---|
| Database file | 544 MiB | 544 MiB | 544 MiB |
| Indexing by following the outbox | 582 s (172 docs/s) | 109 s (919 docs/s) | 392 s (255 docs/s) |
| Rebuild from the records | 377 s | 5.1 s | 357 s |
| Index size on disk | 354 MiB (keyword 25, vector 328) | 328 MiB (keyword 26, vector 302) | 354 MiB (keyword 25, vector 328) |
| Index size per document | 3.7 KB | 3.4 KB | 3.7 KB |
| Process memory, index open | 448 MiB | 400 MiB | 475 MiB |
| Reopen after a clean stop | 1.6 s | 0.9 s | 0.9 s |
| Keyword query p50 / p95 | 5.3 / 10.0 ms | 3.1 / 5.7 ms | 1.3 / 2.0 ms |
| Vector query p50 / p95 | 2.7 / 5.9 ms | 35.9 / 72.8 ms | 1.7 / 2.8 ms |
| Hybrid query p50 / p95 | 3.2 / 4.8 ms | 30.3 / 41.6 ms | 2.5 / 3.3 ms |
| Recall@10 of USearch against exact search | 0.45 (200 queries) | exact by definition | not measured in this run |

Process memory is the working set reported by Windows (`tasklist`) after the queries; before indexing it was
50 to 56 MiB.

## What the numbers say

1. **Query latency is fine at this size.** Every configuration answers in a few milliseconds, except vector search
   with the exact index, which compares the query with all 200,000 vectors and takes 30 to 40 ms.
2. **The vectors dominate the size.** About 90% of the index is the vectors (384 numbers of 4 bytes per chunk, plus
   the graph for USearch). The keyword index is 25 MiB for 54 MiB of text. The index is about 65% of the size of the
   database, which itself holds the same vectors inside the records.
3. **USearch is slow to fill here: this is the main cost.** Adding vectors takes almost all of the 6 to 10 minutes;
   the same run with the exact index rebuilds in 5 seconds. Vectors are added one at a time on one thread; adding
   them from several threads is the obvious improvement and was not done.
4. **USearch recall on this data is poor: 0.45 at 100,000 documents, 0.72 in a trial at 5,000.** That means it
   returned fewer than half of the true ten nearest documents. The cause was not established for this run. The likely one is the
   data: hashed vectors of random text built from the same common words are all very close to each other, and a
   separate direct test showed that USearch misses most entries when vectors are near-identical (143 of 200 not
   found, against none with well-separated vectors; ADR 0008, "Not covered"). Real embeddings are more spread out.
   But for this corpus that is an inference, not a measurement, and the
   settings used (connectivity 16, expansion 128 when adding and 64 when searching) were not tuned. **Before relying
   on USearch, recall must be measured with real embeddings.** The tests check that USearch finds a document by its
   own vector; they do not check recall.
5. **Following the outbox is slower than rebuilding** (919 against about 20,000 docs/s with the exact index). Each
   batch of 1,000 events ends with a Tantivy commit and a durable database commit for the acknowledgement; a rebuild
   does one of each. Larger batches would narrow this; not tuned.
6. **A sealed index costs little at this size.** The encrypted run is not slower than the plaintext one (the
   differences in the table are machine noise, in the encrypted run's favour). Its cost is memory: the whole index
   is held in memory, here 475 MiB against 448.

## Not measured

- **1,000,000 documents: not attempted.** At the USearch fill rate seen here it would take roughly one to two hours
  per run on this busy machine and about 4 to 5 GiB of memory, and the recall question above should be settled first.
  The disk also ran full once during this work (other jobs share it).
- Real embeddings, real text, other languages than space-separated words.
- Concurrent queries, queries during indexing, cold-cache latency after a restart.
- Linux, macOS, mobile.
- Repeated runs, so no spread is known.
