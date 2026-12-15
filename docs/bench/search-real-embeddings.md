# Vector search on real embeddings: exact against USearch

Measured 16 December 2026 on the `claude/search-for-agents-f2c2c1` branch, on one Windows 11 workstation (x86-64,
USearch reports `haswell, skylake` acceleration) that was **busy with other builds the whole time**. Latencies are
therefore pessimistic and somewhat noisy; recall numbers are not affected by load. One run each.

## Question

The first measurement (`search-100k.md`) used synthetic vectors, and USearch found only 45% of the true ten nearest
there. Does USearch find the right neighbours on real embeddings of Thai and English text, with which settings, how
fast is exact search, and from what size should USearch be recommended?

## Data

- **Text**: Wikipedia articles, Thai and English (`wikimedia/wikipedia`, snapshot `20231101`, read through the
  Hugging Face datasets-server API in pages of 100 rows: 40 pages of Thai at offsets spread across the dump, 35 of
  English). The text is CC BY-SA and is **not committed**; it stays outside the repository.
- **Chunks**: up to 6 chunks of about 600 characters per article (cut at a sentence end or space where possible),
  chunks under 80 characters dropped: **22,306 chunks** (11,764 Thai, 10,542 English) from 7,184 articles.
- **Queries**: 1,679 (900 Thai, 779 English): the title of every 7th article (short, question-like) and the first
  sentence of every 11th (passage-like, up to 200 characters).
- Built by `crates/driply-search/tools/embed-corpus/prepare.mjs` (node).

## Model

**bge-m3** (BAAI, 1024 dimensions, multilingual, good on Thai), **int8 quantized ONNX** build
(`gpahal/bge-m3-onnx-int8`, about 0.56 GB) through fastembed 7.8.2 / ONNX Runtime on the CPU, texts cut at 128
tokens, vectors normalised to length 1. Tool: `crates/driply-search/tools/embed-corpus` (a stand-alone crate, not
part of the workspace or CI).

Why int8 and not the full model: the full-precision bge-m3 (2.2 GB) ran at about 1 text per second on this busy
machine, more than 6 hours for the corpus. The int8 build ran at about 3 texts per second (2 h 12 min for the
corpus, 7 min for the queries). Quantizing the model changes the vectors slightly, not their nature: this run
measures how well USearch approximates exact search on vectors of real bge-m3 shape, which is the question. A
smaller model (multilingual-e5-small, 384 dimensions) was about three times faster in a short trial; bge-m3 int8
was kept because it was the model asked for and finished in an acceptable time.

## Method

`cargo run --release -p driply-search --features usearch --example real_recall -- corpus.f32 queries.f32 1024 --grow 200000`

- Ground truth: Driply's exact vector index (`ExactVectorIndex`, brute force over every vector), ten nearest per
  query.
- recall@10 = share of the true ten nearest that the approximate index returned, averaged over all 1,679 queries.
- Each USearch setting is built once from all 22,306 vectors, then searched with four search expansions.
- Self-recall: every 20th stored vector used as a query must find itself.
- Near-duplicates: share of sampled chunks with another chunk at cosine similarity above 0.98 (the case where
  USearch was seen to miss results, ADR 0008 "Not covered").
- Growth: exact query time on 200,000 vectors (the corpus repeated, each copy changed a little), 200 queries.

## Results

| engine | settings | build | query p50 ms | query p95 ms | recall@10 |
|---|---|---|---|---|---|
| Driply exact | brute force, f32 | 0.3 s | 11.26 | 24.50 | 100% (reference) |
| Driply USearch, before this change | cos, f32, M=16, ef_add=128, ef_search=64 | 42.6 s | 1.04 | 1.82 | 93.3% |
| Driply USearch, now | cos, f32, M=16, ef_add=128, ef_search=256 | 43.2 s | 4.28 | 7.85 | 98.6% |
| USearch | Cos, F32, M=16, ef_add=128, ef_search=64; 128 MiB | 25.0 s | 0.70 | 0.97 | 93.2% |
| USearch | Cos, F32, M=16, ef_add=128, ef_search=128 | 25.0 s | 1.14 | 1.73 | 96.6% |
| USearch | Cos, F32, M=16, ef_add=128, ef_search=256 | 25.0 s | 1.89 | 2.38 | 98.6% |
| USearch | Cos, F32, M=16, ef_add=128, ef_search=512 | 25.0 s | 3.35 | 4.23 | 99.6% |
| USearch | IP, F32, M=16, ef_add=128, ef_search=64; 128 MiB | 33.6 s | 0.83 | 1.35 | 93.2% |
| USearch | IP, F32, M=16, ef_add=128, ef_search=128 | 33.6 s | 1.38 | 2.14 | 96.6% |
| USearch | IP, F32, M=16, ef_add=128, ef_search=256 | 33.6 s | 2.50 | 3.88 | 98.6% |
| USearch | IP, F32, M=16, ef_add=128, ef_search=512 | 33.6 s | 4.50 | 6.81 | 99.6% |
| USearch | Cos, F32, M=32, ef_add=256, ef_search=64; 128 MiB | 99.5 s | 1.33 | 2.07 | 96.5% |
| USearch | Cos, F32, M=32, ef_add=256, ef_search=128 | 99.5 s | 2.14 | 3.08 | 98.7% |
| USearch | Cos, F32, M=32, ef_add=256, ef_search=256 | 99.5 s | 3.56 | 4.79 | 99.5% |
| USearch | Cos, F32, M=32, ef_add=256, ef_search=512 | 99.5 s | 6.33 | 8.85 | 99.9% |
| USearch | Cos, F16, M=32, ef_add=256, ef_search=64; 64 MiB | 40.0 s | 0.69 | 0.87 | 96.5% |
| USearch | Cos, F16, M=32, ef_add=256, ef_search=128 | 40.0 s | 1.19 | 1.51 | 98.7% |
| USearch | Cos, F16, M=32, ef_add=256, ef_search=256 | 40.0 s | 2.12 | 2.74 | 99.5% |
| USearch | Cos, F16, M=32, ef_add=256, ef_search=512 | 40.0 s | 3.72 | 4.67 | 99.9% |
| USearch | Cos, I8, M=32, ef_add=256, ef_search=64; 32 MiB | 20.9 s | 0.48 | 0.67 | 90.5% |
| USearch | Cos, I8, M=32, ef_add=256, ef_search=128 | 20.9 s | 0.81 | 1.17 | 91.9% |
| USearch | Cos, I8, M=32, ef_add=256, ef_search=256 | 20.9 s | 1.54 | 2.09 | 92.5% |
| USearch | Cos, I8, M=32, ef_add=256, ef_search=512 | 20.9 s | 2.54 | 3.51 | 92.6% |

(M = connectivity, ef_add / ef_search = expansion when adding / searching. "MiB" is USearch's own memory figure
for the index. The Driply rows go through Driply's index code, which adds vectors one at a time; the raw rows use
USearch directly.)

- **Self-recall**: every setting found all 1,116 sampled stored vectors among their own ten nearest.
- **Near-duplicates**: 3 of 1,116 sampled chunks (0.3%) have another chunk above 0.98 similarity. This corpus has
  little boilerplate; a corpus of templated documents would have many more, and USearch is known to miss among
  near-identical vectors.
- **Exact search as the corpus grows**: 11 ms (p50) at 22,306 vectors; **59 ms p50, 99 ms p95 at 200,000**. It grows
  in step with the number of vectors, so about 0.3 s per query at 1,000,000 can be expected.

## What it means

1. **On real embeddings USearch is accurate**, unlike the synthetic run: 93% with the settings Driply had, 98.6%
   with a wider search (ef_search 256), 99.5–99.9% with denser graphs. The 45% of the synthetic run came from
   random vectors, which have no near neighbours to find.
2. **Driply's search expansion is now 256** (it was 64): 98.6% instead of 93.3%, for about 3 ms more per query
   through Driply's query path (p50 1.0 ms to 4.3 ms; raw USearch: 0.7 ms to 1.9 ms; the "now" row was measured in a
   second run, in which exact search measured 8.8 ms). It is a query-time setting, so saved indexes keep working. The other settings stay (cosine, f32, M=16).
3. **Cosine and inner product give identical recall** (the vectors are normalised); cosine was slightly faster here.
4. **Half precision (F16) costs nothing measurable** in recall and halves the memory. Driply does not offer it as a
   setting yet; it is the natural next option for large indexes.
5. **8-bit (I8) is not recommended**: recall stops at about 92.5% however wide the search.
6. **Exact search stays the default.** Up to roughly **100,000 chunks** it answers in tens of milliseconds even on a
   busy machine, needs no C++ and never misses. **Above about 100,000 chunks USearch is recommended**: at 200,000
   exact search takes 60–100 ms per query and keeps growing; USearch stays at 1–3 ms. Building a USearch index is
   the cost: 25–100 s for 22,306 vectors here, and it grows a little faster than the number of vectors.

## Not measured

- Whether the nearest chunks are the *right* answers (relevance). This run compares approximate with exact.
- The full-precision bge-m3 vectors (the int8 model was used), other models, other dimensions.
- USearch at 200,000 real vectors (only exact search was timed at that size, on perturbed copies).
- Linux and macOS; a quiet machine.
