# DRIP-009 — DriplyBench

Targets, not measurements: Nano 250–500 KB; core <1 MB; idle RSS <5 MB; warm open <5 ms; cached lookup <1 microsecond; batched 1M records/s. Size budgets apply to stripped release executables with declared feature sets. Standard embedded target 1–3 MB. Revisit targets after baseline; never weaken durability to meet them.

## Benchmark protocol
Compare redb, LMDB, SQLite for equivalent embedded KV workloads. Record CPU, RAM, OS, filesystem, SSD, compiler, dependency versions, flags and commit semantics. Dataset: 1M and 10M records, 16-byte keys, 128-byte and 4 KiB values; uniform and skewed access; 1/8/32 readers; batch sizes 1/100/1000. Separate warm-cache and cold-cache runs. Use fixed seeds, warmup, five independent repetitions, report median and range. Measure end-to-end p50/p95/p99, throughput, RSS/PSS where supported, mapped bytes, disk footprint and write amplification. Include open, recovery and checkpoint timings.

Search: same corpus, embeddings and filters; report recall@10 against exact ground truth, latency and index build cost. Compare at equivalent retrieval quality. Agent workload: mixed state CAS, append, recent memory, context retrieval and checkpoint. Report durability mode and transaction batch explicitly.

Gate: correctness first; investigate >5% reproducible throughput or p99 regression on controlled runner; track binary and memory budgets. Publish scripts and raw results. No global fastest claim from a single microbenchmark.
