"""Score the pilot's search on questions.json: is the expected file among the first 1 and 5 passages,
and does the first passage from that file contain the expected words? By words only, by meaning
only, and both fused.

    uv run --project sdk/python python pilots/local-agent/eval.py <db file> --embed <embed-corpus.exe>
"""

import argparse
import json
import sys
import tempfile
import time
from pathlib import Path

import driply

from bridge import DIMENSIONS, DOCS, embed, open_db

HERE = Path(__file__).resolve().parent


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser()
    parser.add_argument("db", type=Path)
    parser.add_argument("--embed", type=Path, required=True)
    parser.add_argument("--model", default="bge-m3-int8")
    parser.add_argument("--questions", type=Path, default=HERE / "questions.json")
    args = parser.parse_args()
    questions = json.loads(args.questions.read_text("utf-8"))
    with tempfile.TemporaryDirectory() as tmp:
        started = time.perf_counter()
        vectors = embed(args.embed, args.model, [q["q"] for q in questions], Path(tmp) / "q")
        embed_s = time.perf_counter() - started
    modes = {"words": lambda q, v: (q, None), "meaning": lambda q, v: (None, v), "both": lambda q, v: (q, v)}
    totals = {m: {"top1": 0, "top5": 0, "words": 0, "ms": 0.0} for m in modes}
    rows = []
    with open_db(args.db) as db:
        index = db.open_search(
            collections=[DOCS], keyword="basic", vector={"model": args.model, "dimensions": DIMENSIONS[args.model]},
            name="pilot-docs", dir=args.db.parent / "search-docs",
        )
        index.sync()
        for question, vector in zip(questions, vectors, strict=True):
            want = question["expect"]
            row = {"q": question["q"]}
            for mode, pick in modes.items():
                text, vec = pick(question["q"], vector)
                t = time.perf_counter()
                hits = index.search(text, vector=vec, limit=5).hits
                totals[mode]["ms"] += (time.perf_counter() - t) * 1000
                files = [(h.document.get("meta") or {}).get("file") for h in hits]
                wanted = want["file"].split()  # any of these files
                rank = next((i + 1 for i, f in enumerate(files) if f in wanted), None)
                words = rank is not None and all(
                    w.lower() in hits[rank - 1].document["text"].lower() for w in want["words"]
                )
                totals[mode]["top1"] += rank == 1
                totals[mode]["top5"] += rank is not None
                totals[mode]["words"] += words
                row[mode] = rank
            rows.append(row)
        index.close()
    n = len(questions)
    print(f"{n} questions; embedding them took {embed_s:.1f} s (model load included)\n")
    print(f"{'question':58} words meaning both")
    for row in rows:
        cell = lambda r: f"{r if r else '-':>5}"  # noqa: E731
        print(f"{row['q'][:58]:58} {cell(row['words'])} {cell(row['meaning'])} {cell(row['both'])}")
    print()
    for mode, t in totals.items():
        print(f"{mode:8} file first: {t['top1']}/{n}  in top 5: {t['top5']}/{n}  expected words in it: {t['words']}/{n}  avg {t['ms'] / n:.1f} ms")


if __name__ == "__main__":
    main()
