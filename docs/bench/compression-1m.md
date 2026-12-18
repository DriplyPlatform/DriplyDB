# Compression (ADR 0014): footprint, read and write cost, quantized vectors

Measured 17 December 2026 on the `claude/compression-drip014-8dc430` branch, one Windows 11 workstation
(x86-64, 12 logical CPUs, NVMe), release builds. **The machine was saturated the whole time** (five sessions
building and benchmarking at once, CPU at 100%): the same 1M-record load that took 111 s for 128-byte values on an
idle machine (`1m-128b.txt`) took 90 minutes here. Footprint and recall numbers do not depend on load; **every
time and rate below is pessimistic and noisy**, and runs that overlapped are marked. One run each.

## 1. Where a redb file's space goes

`crates/driply-bench/examples/redb_footprint.rs` loads records exactly as `driply-bench` does (1,000 per durable
commit, 16-byte keys), reads redb's own accounting, then compacts. Numbers and conclusions are in ADR 0014
("Findings"); in short:

| Load | File / logical | Leaf fill | Never-used file tail | After `compact(Maximum)` |
|---|---:|---:|---:|---:|
| 1M x 128 B, keys spread | 1.66 | 65% | 6% | 1.12 |
| 1M x 128 B, keys in order | 1.66 | 92% | 33% | 1.11 |
| 3M x 128 B, keys spread | 2.21 | 64% | 29% | 1.11 |
| 1M x 512 B text, keys spread | 2.05 | 69% | 28% | 1.08 |
| 100k x 4 KiB, keys spread | 2.76 | one value per 8 KiB page | 27% | 2.00 |

The 2.5x at 10M records is page fill after random inserts (about two-thirds) plus redb growing the file in large
steps; the record envelope is 13 of 172 bytes per record. `Db::compact` brings redb to 1.1x, below SQLite's 1.22.

## 2. Value compression at 1M records

`driply-bench --records 1000000 --reps 1 --text --value-bytes 1024 [--compress] [--compress-dict] [--encrypt]`.
`--text` values are agent-memory-like documents: a map with kind, agent, created_at, importance, tags and a text
field of about 1 KiB of made-up words with a Zipf distribution over a 4,000-word vocabulary (repetitive like prose,
but less than real English; real text usually compresses better). zstd level 3. With `--compress-dict` a 110 KiB
dictionary is trained on the first 10,000 records once they are loaded, set, and those records rewritten; that
time is reported separately and left out of the load rate.

**Incomplete (work in progress).** Only one 1M run finished: redb with zstd level 3, no dictionary
(`compression-1m-1kib-zstd-redb.txt`). The plain baseline, the dictionary run and the encrypted runs were stopped
on 18 December 2026 when the shared disk ran out of space, and the finished run spanned a machine suspend (78,445 s
elapsed), so **its times and rates are not usable**. What it does show:

| redb, 1M x ~1 KiB text documents, zstd 3 | per record |
|---|---:|
| value bytes before compression | 1,160 |
| logical bytes stored (key + envelope + compressed value) | 735 |
| records stored compressed | 100% |
| file size | 2,282 (2.28 GB, file / logical 3.1) |

- Compression cut the logical bytes per record by **37%** (1,160 B of value to about 690 B, plus the key).
- **The file did not shrink**: 2,281,705,472 bytes, exactly the size of the uncompressed redb file in the plain run (whose
  other results were lost when it was stopped). redb grows the file in large regions (finding 3 above), so at this size a 37% smaller
  payload still lands in the same region step. Footprint gains from compression show on disk only together with
  `Db::compact` (or past the next growth step); the smoke run at 20,000 records with a dictionary went from 1,160
  to 446 logical bytes per record (62% smaller).
- To finish: rerun plain, `--compress`, `--compress --compress-dict` on redb, SQLite and LMDB, and the two
  `--encrypt` runs on redb, on an idle machine, and add `Db::compact` before measuring the footprint.

## 3. Quantized vectors (driply-search)

`cargo run --release -p driply-search --example quantization_recall -- 50000 <dims> 500`: 50,000 synthetic
vectors shaped like embeddings (a shared offset, dimensions of unequal scale, 256 clusters of varying spread),
500 queries drawn the same way, recall@10 against exact 32-bit search. Bytes per vector are what the engine saves (the key not counted). Latency is the whole brute-force scan on
one thread, on the busy machine.

| Engine | 1024 dims: bytes/vector | ms/query | recall@10 | 384 dims: bytes/vector | ms/query | recall@10 |
|---|---:|---:|---:|---:|---:|---:|
| `Exact` (32-bit, default) | 4,096 | 144 | 1.000 | 1,536 | 65 | 1.000 |
| `ExactInt8` | 1,028 | 139 | **0.976** | 388 | 52 | **0.978** |
| `ExactBinary` | 128 | 20 | 0.440 | 48 | 14 | 0.366 |
| binary, then int8 re-rank of 4 x k | 1,156 | 26 | 0.911 | 436 | 12 | 0.843 |
| binary, then int8 re-rank of 10 x k | 1,156 | 25 | 0.976 | 436 | 16 | 0.975 |
| binary, then int8 re-rank of 30 x k | 1,156 | 28 | 0.976 | 436 | 13 | 0.978 |

- **int8 keeps 97.6 to 97.8% of the true ten nearest at a quarter of the memory.** Its scan is not faster in this
  build (the asymmetric dot product converts each byte back to a float; no SIMD kernel).
- **Binary alone is not usable** for ranking (37 to 44%); as a first pass with int8 re-ranking of the best 10 x k
  candidates it matches int8's recall at about 5 to 6 times the speed. The re-ranking pass exists only in the
  example; the engines do not offer it yet (ADR 0014, not covered).
- Synthetic vectors only. The real-embedding corpus of `search-real-embeddings.md` (bge-m3 over Thai and English
  Wikipedia) was not on this machine; `quantization_recall --files corpus.f32 queries.f32 1024` runs the same
  comparison on it and should be run before recommending int8 for Thai text.
