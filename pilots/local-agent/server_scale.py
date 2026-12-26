"""How driply-server's search time grows with the number of chunks, and what the first
search costs after a restart (each node builds its search index from every record).

    python server_scale.py <pilot_node executable> [--steps 10000,30000,100000]
                           [--dims 1024] [--out result.json]

One node of the `pilot_node` example. The chunks are made up: about 150 words each
drawn with a Zipf distribution from a 5,000-word vocabulary, and vectors in 256
clusters, normalised. Search quality is not measured here, only time: exact vector
search and the word index cost the same for made-up and real text of the same size.
Run with a Python that has driply, grpcio and numpy.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
from pathlib import Path
from typing import Any

import numpy as np

from cluster_agents import Group
from driply.server import Server

MODEL = "synthetic-1024"


def corpus_words(rng: np.random.Generator, vocab: list[str], count: int) -> str:
    ranks = rng.zipf(1.15, size=count)
    return " ".join(vocab[(r - 1) % len(vocab)] for r in ranks)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("pilot_node")
    ap.add_argument("--steps", default="10000,30000,100000")
    ap.add_argument("--dims", type=int, default=1024)
    ap.add_argument("--queries", type=int, default=30)
    ap.add_argument("--batch", type=int, default=100)
    ap.add_argument("--nodes", type=int, default=1, help="1: restart the node; 3: stop the leader (failover)")
    ap.add_argument("--out", type=Path)
    args = ap.parse_args()
    steps = [int(x) for x in args.steps.split(",")]
    rng = np.random.default_rng(7)
    syllables = ["ka", "ri", "to", "ne", "sa", "mu", "lo", "pe", "chi", "da", "wa", "ng", "th", "ph", "ai"]
    vocab = sorted({"".join(rng.choice(syllables, size=rng.integers(2, 5))) for _ in range(12000)})[:5000]
    centers = rng.normal(size=(256, args.dims)).astype(np.float32)

    def vector(n: int = 1) -> np.ndarray:
        c = centers[rng.integers(0, len(centers), size=n)]
        v = c + rng.normal(scale=0.6, size=c.shape).astype(np.float32)
        return v / np.linalg.norm(v, axis=1, keepdims=True)

    import shutil
    import tempfile

    scratch = Path(tempfile.mkdtemp(prefix="driply-scale-pilot-"))
    group = Group(args.pilot_node, scratch / "group", nodes=args.nodes)
    ready = group.ready
    nodes = {int(k): v for k, v in ready["addresses"].items()}
    out: dict[str, Any] = {"dims": args.dims, "nodes": args.nodes, "steps": []}

    def connect() -> Server:
        return Server(
            ready["address"],
            ready["writer"],
            ca_file=ready["ca_file"],
            server_name=ready["server_name"],
            timeout=600,
            nodes=nodes,
            retries=50,
        )

    def timed(s: Server, **kw: Any) -> float:
        t = time.perf_counter()
        s.search(["chunks"], limit=10, **kw)
        return (time.perf_counter() - t) * 1000

    def summary(xs: list[float]) -> dict[str, float]:
        xs = sorted(xs)
        return {
            "p50": round(statistics.median(xs), 1),
            "p95": round(xs[int(0.95 * (len(xs) - 1))], 1),
            "max": round(xs[-1], 1),
        }

    try:
        loaded = 0
        s = connect()
        for target in steps:
            t0 = time.perf_counter()
            while loaded < target:
                n = min(args.batch, target - loaded)
                vs = vector(n)
                ops = []
                for k in range(n):
                    text = corpus_words(rng, vocab, 150)
                    ops.append(
                        s.op_put_document(
                            "chunks",
                            f"c{loaded + k:07}",
                            text,
                            acl=["*"],
                            chunks=[(0, len(text.encode()), vs[k].tolist())],
                            model=MODEL,
                        )
                    )
                s.execute(ops)
                loaded += n
            load_s = time.perf_counter() - t0
            word_queries = [" ".join(vocab[int(i)] for i in rng.integers(0, 300, size=3)) for _ in range(args.queries)]
            vector_queries = vector(args.queries)
            # The first search after loading catches the index up on everything new.
            catch_up = timed(s, text=word_queries[0], vector=vector_queries[0].tolist(), model=MODEL)
            words = [timed(s, text=q) for q in word_queries]
            vectors = [timed(s, vector=v.tolist(), model=MODEL) for v in vector_queries]
            hybrid = [
                timed(s, text=q, vector=v.tolist(), model=MODEL)
                for q, v in zip(word_queries, vector_queries, strict=True)
            ]
            deep = [timed(s, text=q, offset=900) for q in word_queries[:10]]
            if args.nodes == 1:
                # Restart: the node builds its search indexes again, from every record.
                s.close()
                group.command("stop 1")
                t1 = time.perf_counter()
                started = group.command("start 1")
                restart_ms = (time.perf_counter() - t1) * 1000
                s = connect()
                for _ in range(100):
                    try:
                        s.info()
                        break
                    except Exception:  # noqa: BLE001 - the node is still starting
                        time.sleep(0.1)
            else:
                # Failover: stop the leader; the client finds the new one, whose indexes
                # were kept warm while it was a follower.
                old = group.command("leader")["leader"]
                started = group.command(f"stop {old}")
                t1 = time.perf_counter()
                while group.command("leader")["leader"] in (None, old):
                    time.sleep(0.05)
                restart_ms = (time.perf_counter() - t1) * 1000
            first_words = timed(s, text=word_queries[1])
            first_vector = timed(s, vector=vector_queries[1].tolist(), model=MODEL)
            first_hybrid = timed(s, text=word_queries[2], vector=vector_queries[2].tolist(), model=MODEL)
            if args.nodes > 1:
                group.command(f"start {old}")
            step = {
                "chunks": loaded,
                "load_s": round(load_s, 1),
                "load_chunks_per_s": round((loaded - (out["steps"][-1]["chunks"] if out["steps"] else 0)) / load_s, 1),
                "first_search_after_load_ms": round(catch_up, 1),
                "words_ms": summary(words),
                "vector_ms": summary(vectors),
                "hybrid_ms": summary(hybrid),
                "words_page_offset_900_ms": summary(deep),
                "restart" if args.nodes == 1 else "failover": started,
                "node_start_ms" if args.nodes == 1 else "new_leader_after_ms": round(restart_ms, 1),
                "first_search_after_restart_ms" if args.nodes == 1 else "first_search_on_new_leader_ms": {
                    "words": round(first_words, 1),
                    "vector": round(first_vector, 1),
                    "hybrid": round(first_hybrid, 1),
                },
            }
            out["steps"].append(step)
            print(json.dumps(step), flush=True)
        s.close()
    finally:
        group.close()
        out["data_bytes"] = sum(f.stat().st_size for f in (scratch / "group").rglob("*") if f.is_file())
        shutil.rmtree(scratch, ignore_errors=True)
    text = json.dumps(out, indent=2)
    if args.out:
        args.out.write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
