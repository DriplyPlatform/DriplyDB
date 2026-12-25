# Compression (ADR 0014): footprint, read and write cost, quantized vectors

Section 2 was measured on 25 December 2026 on an otherwise idle machine (see there). Sections 1 and 3 were measured 17 December 2026 on the `claude/compression-drip014-8dc430` branch, one Windows 11 workstation
(x86-64, 12 logical CPUs, NVMe), release builds. **The machine was saturated the whole time** (five sessions
building and benchmarking at once, CPU at 100%): the same 1M-record load that took 111 s for 128-byte values on an
idle machine (`1m-128b.txt`) took 90 minutes here. Footprint and recall numbers do not depend on load; **every
time and rate in those sections is pessimistic and noisy**, and runs that overlapped are marked. One run each.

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

**Results, 25 December 2026** (redb only, one run each, the same workstation running nothing else, on battery).
The laptop went into standby during two runs; both were rerun. The dictionary rerun was hit again after its load
had finished, so only its sizes and its load rate are shown. Files: `compression-1m-1kib-{plain,zstd,zstd-dict,plain-enc,zstd-enc}-redb.{txt,json}`.

| redb, 1M x ~1 KiB text documents | plain | zstd 3 | zstd 3 + dictionary | encrypted | zstd 3 + encrypted |
|---|---:|---:|---:|---:|---:|
| logical bytes stored per record | 1,199 | 735 (-39%) | **448 (-63%)** | 1,199 | 735 |
| file size per record | 2,282 | 2,282 | **1,141** | 2,282 | 2,282 |
| file size, 1M records | 2.28 GB | 2.28 GB | **1.14 GB** | 2.28 GB | 2.28 GB |
| bytes written to disk per record, load | 13.6 KB | 11.4 KB | 9.8 KB | 13.6 KB | 11.4 KB |
| load, 1,000 per commit (records/s) | 5,740 | 6,172 | 4,902 | 4,221 | 4,459 |
| dictionary: train + rewrite 10,000 records | | | 2.2 s | | |
| write, 1 per commit (records/s) | 295 | 658 | (spoiled) | 305 | 298 |
| agent step p50 (ms) | 3.0 | 4.5 | (spoiled) | 3.3 | 1.7 |
| point read, uniform, 1 thread (ops/s) | 5,447 | 7,029 | (spoiled) | 6,061 | 31,149 |
| point read, uniform, 32 threads (ops/s) | 9,732 | 20,169 | (spoiled) | 14,073 | 36,081 |
| range scan, per record p50 (µs) | 45 | 19 | (spoiled) | 42 | 16 |

- **Compression cuts what is stored by 39%, and by 63% with a dictionary** trained on the first 10,000 records
  (training and rewriting them took 2.2 s).
- **The file shrinks only when it crosses one of redb's growth steps.** zstd alone stays at exactly 2,281,705,472
  bytes, the plain file's size; the dictionary run halves it to 1.14 GB. To get the space back otherwise, run
  `Db::compact` after a large load; this bench does not measure the file after compacting.
- **Compression costs no write speed** at 1,000 records per commit (6,172 against 5,740 records/s) and writes
  about 16% fewer bytes to disk per record (28% with the dictionary).
- **Reads and scans get faster with compression,** because there are fewer pages to read: range scans took less
  than half the time per record, and 32-thread reads about twice the rate. The 31,149 reads/s of the zstd +
  encrypted run is far above the others and probably the file cache, not the format; one run each, so treat
  read rates as rough.
- **Encryption costs about a quarter of the load rate** (4,221 against 5,740 records/s plain) and leaves sizes
  unchanged; encrypted reads were not slower here.
- Still to do: SQLite and LMDB with the same flags, three repetitions on mains power, the dictionary run's read
  and write times, and the footprint after `Db::compact`.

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
