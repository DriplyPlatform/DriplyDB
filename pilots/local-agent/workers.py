"""Two agents sharing one task queue in one Driply database: leases, fencing tokens, a worker that
stalls past its lease, and a worker process killed while it holds a lease.

    uv run --project sdk/python python pilots/local-agent/workers.py <db file>

A Driply file is open in one process at a time (the second gets "file locked"), so agents of one
machine share it as threads of one process, or reach it through driply-server. Each task here is a
question from questions.json; doing it means searching (by words) and recording the answer.
"""

import argparse
import json
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path

import driply

from bridge import DOCS, open_db

HERE = Path(__file__).resolve().parent
TTL_MS = 800


def now_ms() -> int:
    return int(time.time() * 1000)


def work(db: driply.Database, index: driply.SearchIndex, task_id: str, question: str) -> list[str]:
    return [h.id for h in index.search(question, limit=3).hits]


def worker(name: str, db: driply.Database, index: driply.SearchIndex, ids: list[str], log: list, stall: str | None) -> None:
    """Take every task it can; on `stall` it holds the lease past its expiry, then tries to finish."""
    for task_id in ids:
        try:
            task = db.lease_task(task_id, name, ttl_ms=TTL_MS, intent={"step": "search"})
        except driply.ConflictError:
            log.append((name, task_id, "lease refused"))
            continue
        passages = work(db, index, task_id, task.payload["question"])
        if task_id == stall:
            time.sleep(TTL_MS * 2.5 / 1000)  # paused (a GC pause, a sleeping laptop) past the lease
        try:
            db.finish_task(task_id, task.fencing_token, "completed", {"by": name, "passages": passages})
            log.append((name, task_id, f"completed with token {task.fencing_token}"))
        except driply.ConflictError as exc:
            log.append((name, task_id, f"finish refused: {str(exc)[:90]}"))


def retry_expired(name: str, db: driply.Database, index: driply.SearchIndex, ids: list[str], log: list) -> None:
    """A sweeper: retake tasks whose lease ran out without a result."""
    deadline = time.time() + 10
    while time.time() < deadline:
        tasks = [db.get_task(i) for i in ids]
        if all(t.status in ("completed", "failed") for t in tasks):
            return
        left = [t.id for t in tasks if t.status == "leased"]
        for task_id in left:
            task = db.get_task(task_id)
            if now_ms() < task.lease_expires_ms:
                continue
            try:
                task = db.lease_task(task_id, name, ttl_ms=TTL_MS)
            except driply.ConflictError:
                continue
            db.finish_task(task_id, task.fencing_token, "completed", {"by": name, "passages": work(db, index, task_id, task.payload["question"])})
            log.append((name, task_id, f"retook an expired lease, completed with token {task.fencing_token}"))
        time.sleep(0.1)


def child(db_path: Path, task_id: str) -> None:
    """Lease a task and hang, holding the lease, until killed."""
    with open_db(db_path) as db:
        task = db.lease_task(task_id, "doomed-process", ttl_ms=TTL_MS)
        print(f"leased {task_id} token {task.fencing_token}", flush=True)
        time.sleep(60)


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser()
    parser.add_argument("db", type=Path)
    parser.add_argument("--child", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.child:
        return child(args.db, args.child)

    questions = [q["q"] for q in json.loads((HERE / "questions.json").read_text("utf-8"))]
    run = f"run{now_ms()}"
    ids = [f"{run}-q{i:02d}" for i in range(len(questions))]

    with open_db(args.db) as db:
        for task_id, question in zip(ids, questions, strict=True):
            db.create_task(task_id, {"question": question})
        index = db.open_search(collections=[DOCS], keyword="basic", name="pilot-workers")
        index.sync()

        # 1. Two agents race over the same queue, in opposite orders; agent-a stalls on one task.
        log: list = []
        stall = ids[3]
        a = threading.Thread(target=worker, args=("agent-a", db, index, ids, log, stall))
        b = threading.Thread(target=worker, args=("agent-b", db, index, list(reversed(ids)), log, None))
        started = time.perf_counter()
        sweeper = threading.Thread(target=retry_expired, args=("sweeper", db, index, ids, log))
        a.start(); b.start(); sweeper.start(); a.join(); b.join(); sweeper.join()
        took = time.perf_counter() - started

        events = Counter(e[2].split(" with")[0].split(":")[0] for e in log)
        finished = {i: db.get_task(i) for i in ids}
        by = Counter(t.outcome["by"] for t in finished.values() if t.status == "completed")
        print(f"1. two agents, {len(ids)} tasks, {took:.1f} s")
        print(f"   outcomes: {dict(events)}")
        print(f"   completed by: {dict(by)}; all completed: {all(t.status == 'completed' for t in finished.values())}")
        for e in log:
            if e[1] == stall:
                print(f"   stalled task {stall}: {e[0]}: {e[2]}")

        # 2. A worker process is killed while it holds a lease.
        doomed = f"{run}-doomed"
        db.create_task(doomed, {"question": questions[0]})
        index.close()
    # the child needs the file: one process at a time
    proc = subprocess.Popen([sys.executable, __file__, str(args.db), "--child", doomed], stdout=subprocess.PIPE, text=True)
    print("2. " + proc.stdout.readline().strip() + "; killing that process")
    proc.kill(); proc.wait()
    with open_db(args.db) as db:
        index = db.open_search(collections=[DOCS], keyword="basic", name="pilot-workers")
        index.sync()
        held = db.get_task(doomed)
        print(f"   after the kill: status {held.status}, owner {held.owner}")
        try:
            db.lease_task(doomed, "restarted", ttl_ms=TTL_MS)
            print("   UNEXPECTED: leased before the old lease expired")
        except driply.ConflictError:
            print("   a new worker is refused until the old lease expires")
        time.sleep(max(0, held.lease_expires_ms - now_ms()) / 1000 + 0.05)
        task = db.lease_task(doomed, "restarted", ttl_ms=TTL_MS)
        db.finish_task(doomed, task.fencing_token, "completed", {"by": "restarted"})
        print(f"   then leased with token {task.fencing_token} (old {held.fencing_token}) and completed")
        try:
            db.finish_task(doomed, held.fencing_token, "failed", {"by": "doomed-process"})
            print("   UNEXPECTED: the old token was accepted")
        except driply.ConflictError:
            print("   the dead worker's old token is refused")
        index.close()


if __name__ == "__main__":
    main()
