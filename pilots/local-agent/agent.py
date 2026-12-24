"""A small local agent over the documents bridge.py loaded: everything it knows and does is in
one Driply database file.

    uv run --project sdk/python python pilots/local-agent/agent.py <db file> ask "<question>"
    ... agent.py <db file> remember "<fact>"
    ... agent.py <db file> status
    options: --embed <embed-corpus.exe> --model bge-m3-int8   (search by meaning too)
             --principal <name>                                (who is asking; default "*")

An answer is a retrieval answer: the best passages with their file and pages, and what the agent
remembered that matches. No language model writes text (the pilot tests the database, and it runs
with no network). Each question is a task, leased with a fencing token and finished with its
outcome; the question and the passages it was answered from are kept as an episodic memory; the
agent's counters are its checkpoint; every step is an event in "pilot_agent".
"""

import argparse
import hashlib
import json
import os
import socket
import sys
import time
from pathlib import Path

import driply

from bridge import DIMENSIONS, DOCS, ResidentEmbedder, open_db

AGENT = "pilot-agent"
SCOPE = "pilot"
STREAM = "pilot_agent"


def now_ms() -> int:
    return int(time.time() * 1000)


class Agent:
    def __init__(self, db: driply.Database, folder: Path, exe: Path | None, model: str) -> None:
        self.db, self.exe, self.model = db, exe, model
        self.worker = f"{socket.gethostname()}:{os.getpid()}"
        vector = {"model": model, "dimensions": DIMENSIONS[model]} if exe else None
        # Search indexes are files of their own beside the database; they follow its change feed.
        self.docs = db.open_search(collections=[DOCS], keyword="basic", vector=vector, name="pilot-docs", dir=folder / "search-docs")
        self.memories = (
            db.open_search(memory=vector, name="pilot-memory", dir=folder / "search-memory") if vector else None
        )
        self.embedder = ResidentEmbedder(exe, model) if exe else None
        self.docs.sync()
        if self.memories is not None:
            self.memories.sync()

    def close(self) -> None:
        self.docs.flush()
        self.docs.close()
        if self.memories is not None:
            self.memories.flush()
            self.memories.close()
        if self.embedder is not None:
            self.embedder.close()

    def vector(self, text: str) -> list[float] | None:
        return None if self.embedder is None else self.embedder(text)

    def event(self, kind: str, **data: object) -> None:
        self.db.append(STREAM, f"{kind}:{now_ms()}:{os.getpid()}:{data.get('task', '')}", {"kind": kind, "at": now_ms(), **data})

    def bump(self, counter: str) -> None:
        """The agent's counters, saved as its checkpoint (optimistic: retried on a conflict)."""
        for _ in range(5):
            saved = self.db.get_checkpoint(AGENT)
            state = dict(saved.payload) if saved else {}
            state[counter] = int(state.get(counter, 0)) + 1
            state["last_at"] = now_ms()
            try:
                self.db.checkpoint(AGENT, state, expected_version=saved.version if saved else 0)
                return
            except driply.ConflictError:
                continue

    def ask(self, question: str, principal: str, limit: int = 5) -> dict:
        task_id = "ask:" + hashlib.sha256(f"{question}\x00{now_ms()}".encode()).hexdigest()[:20]
        self.db.create_task(task_id, {"question": question, "principal": principal})
        task = self.db.lease_task(task_id, self.worker, ttl_ms=60_000, intent={"step": "search"})
        self.event("task.leased", task=task_id, fencing=task.fencing_token)
        try:
            vector = self.vector(question)
            started = time.perf_counter()
            found = self.docs.search(question, vector=vector, limit=limit, principals=[principal])
            search_ms = (time.perf_counter() - started) * 1000
            passages = []
            for hit in found.hits:
                meta = hit.document.get("meta") or hit.document.get("metadata") or {}
                text = hit.document["text"]
                passages.append({
                    "id": hit.id,
                    "file": meta.get("file"),
                    "pages": meta.get("pages"),
                    "headings": meta.get("headings"),
                    "score": round(hit.score, 4),
                    "by": [k for k, r in (("words", hit.keyword_rank), ("meaning", hit.vector_rank)) if r is not None],
                    "text": text if len(text) <= 600 else text[:600] + "…",
                })
            recalled = self.db.recall(question, scope=SCOPE, limit=3, vector=vector, index=self.memories)
            memories = [{"content": h.memory.content, "kind": h.memory.kind, "score": round(h.score, 4)} for h in recalled.hits]
            answer = {"question": question, "passages": passages, "memories": memories, "search_ms": round(search_ms, 1)}
            self.db.remember(
                f"q:{task_id}",
                f"Asked: {question} | answered from: " + "; ".join(f"{p['file']} p.{p['pages'][0]}" for p in passages[:3]),
                owner_id=AGENT,
                scope=SCOPE,
                kind="episodic",
                source_refs=[p["id"] for p in passages],
                embedding=vector,
                embedding_model_id=self.model if vector else None,
            )
            self.db.finish_task(task_id, task.fencing_token, "completed", {"passages": [p["id"] for p in passages]})
            self.event("task.completed", task=task_id, passages=len(passages))
            self.bump("questions")
            return answer
        except Exception as exc:
            self.db.finish_task(task_id, task.fencing_token, "failed", {"error": str(exc)})
            self.event("task.failed", task=task_id, error=str(exc))
            raise

    def remember(self, fact: str) -> str:
        vector = self.vector(fact)
        memory_id = "fact:" + hashlib.sha256(fact.encode()).hexdigest()[:20]
        self.db.remember(memory_id, fact, owner_id=AGENT, scope=SCOPE, kind="semantic", embedding=vector, embedding_model_id=self.model if vector else None)
        self.event("memory.saved", memory=memory_id)
        self.bump("facts")
        return memory_id

    def status(self) -> dict:
        saved = self.db.get_checkpoint(AGENT)
        return {
            "checkpoint": saved.payload if saved else None,
            "documents": sum(1 for _ in self.db.records("pilot_sources")),
            "chunks": sum(1 for _ in self.db.records(DOCS)),
            "events": self.db.stream_head(STREAM),
            "search": {"lag": self.docs.status().lag.__dict__},
        }


def show(answer: dict) -> None:
    print(f"\nQ: {answer['question']}   ({answer['search_ms']} ms)")
    if not answer["passages"]:
        print("  no passage found")
    for i, p in enumerate(answer["passages"], 1):
        first, last = p["pages"] or (None, None)
        pages = f"p.{first}" if first == last else f"pp.{first}-{last}"
        print(f"\n[{i}] {p['file']} {pages}  score {p['score']} by {'+'.join(p['by'])}")
        print("    " + p["text"].replace("\n", "\n    "))
    if answer["memories"]:
        print("\nremembered:")
        for m in answer["memories"]:
            print(f"  - ({m['kind']}) {m['content']}")


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")  # Thai text on a Windows console
    sys.stdin.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("db", type=Path)
    parser.add_argument("command", choices=["ask", "remember", "status", "serve"])
    parser.add_argument("text", nargs="?")
    parser.add_argument("--embed", type=Path)
    parser.add_argument("--model", default="bge-m3-int8", choices=sorted(DIMENSIONS))
    parser.add_argument("--principal", default="*")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    if args.command in ("ask", "remember") and not args.text:
        parser.error(f"{args.command} needs the text")
    with open_db(args.db) as db:
        agent = Agent(db, args.db.parent, args.embed, args.model)
        try:
            if args.command == "ask":
                answer = agent.ask(args.text, args.principal)
                print(json.dumps(answer, ensure_ascii=False, indent=2)) if args.json else show(answer)
            elif args.command == "serve":
                # One question per line on stdin, answered as one JSON line each; the database,
                # its indexes and the model stay loaded between questions.
                print("ready", flush=True)
                for line in sys.stdin:
                    if line.strip():
                        print(json.dumps(agent.ask(line.strip(), args.principal), ensure_ascii=False), flush=True)
            elif args.command == "remember":
                print(agent.remember(args.text))
            else:
                print(json.dumps(agent.status(), ensure_ascii=False, indent=2, default=str))
        finally:
            agent.close()


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    main()
