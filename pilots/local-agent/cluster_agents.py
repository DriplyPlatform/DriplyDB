"""Pilot round 3: agent processes sharing one three-node driply-server group while its
leader is stopped and started again, and one agent is killed mid-task.

    python cluster_agents.py <pilot_node executable> [--agents 4] [--tasks 300]
                             [--kills 3] [--out result.json]

Run with the Python of sdk/python (it has driply and grpcio). The group is the
`pilot_node` example (throwaway certificates, a scratch folder removed at the end).

One agent also stalls: on its fifth task it stops until its lease has run out and
another agent has leased the task, then tries to finish. Its command must be refused
(the fencing token moved on), and another agent must have done the task.

What the agents do, each in its own process: lease a task, "work" for 20 to 60 ms,
then in one command (all or nothing) write the result document, append a "done"
event, store a memory, and finish the task with the lease's fencing token. A lease
that ran out while the agent worked makes that command fail as a whole (conflict), and
another agent does the task again.

What is checked at the end, against the group:
- every task completed, exactly one result document per task, written by the agent
  the task names as having finished it (so no work of a lost lease got in);
- every result found by searching (all pages);
- memories recalled;
- no error other than "conflict" reached an agent: the client followed the leader
  and retried writes under their command IDs.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import multiprocessing as mp
import random
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

from driply.errors import ConflictError
from driply.server import Server

MODEL = "hash-64"
LEASE_MS = 1500


def embed(text: str, dims: int = 64) -> list[float]:
    """A stand-in embedding: words hashed into buckets. Retrieval quality is not what
    this pilot measures."""
    v = [0.0] * dims
    for word in text.lower().split():
        h = hashlib.blake2b(word.encode(), digest_size=4).digest()
        v[int.from_bytes(h, "little") % dims] += 1.0
    n = math.sqrt(sum(x * x for x in v)) or 1.0
    return [x / n for x in v]


TOPICS = ["electricity tariff", "household debt", "rice exports", "flood relief", "tourism arrivals", "school budget"]


def task_text(i: int) -> str:
    topic = TOPICS[i % len(TOPICS)]
    return f"summarise report {i} on {topic} for the province office"


def connect(ready: dict[str, Any], token: str = "writer") -> Server:
    return Server(
        ready["address"],
        ready[token],
        ca_file=ready["ca_file"],
        server_name=ready["server_name"],
        nodes={int(k): v for k, v in ready["addresses"].items()},
        timeout=5.0,
        retries=20,
    )


# --- one agent process --------------------------------------------------------


def agent(ready: dict[str, Any], name: str, ids: list[str], seed: int, log_path: str, stall_on: int = -1) -> None:
    rng = random.Random(seed)
    done: set[str] = set()
    leases_taken = 0
    log = open(log_path, "a", encoding="utf-8")  # noqa: SIM115 - kept open for the process's life

    def note(**event: Any) -> None:
        event["t"] = time.time()
        log.write(json.dumps(event) + "\n")
        log.flush()

    with connect(ready) as s:
        while len(done) < len(ids):
            order = [i for i in ids if i not in done]
            rng.shuffle(order)
            worked = 0
            for task_id in order:
                if task_id in done:
                    continue
                t0 = time.perf_counter()
                try:
                    lease = s.lease_task(task_id, name, LEASE_MS, intent={"agent": name})
                except ConflictError:
                    continue
                except Exception as e:  # noqa: BLE001 - every other error is the finding
                    note(kind="error", op="lease", task=task_id, error=f"{type(e).__name__}: {e}")
                    time.sleep(0.2)
                    continue
                note(kind="lease", task=task_id, ms=(time.perf_counter() - t0) * 1000, token=lease.fencing_token)
                leases_taken += 1
                if leases_taken == stall_on:
                    # Freeze until the lease has run out and another agent holds the task
                    # (a finish after expiry with nobody else in between is accepted:
                    # the fencing token moves only when someone else leases).
                    note(kind="stall", task=task_id)
                    deadline = time.time() + 60
                    while time.time() < deadline:
                        time.sleep(0.25)
                        state = s.task(task_id)
                        if state is not None and state.owner not in (None, name):
                            break
                time.sleep(rng.uniform(0.02, 0.06))
                n = int(task_id.split("-")[1])
                summary = f"{task_text(n)}: done by {name}"
                t1 = time.perf_counter()
                try:
                    s.execute(
                        [
                            s.op_put_document(
                                "results",
                                task_id,
                                summary,
                                acl=["*"],
                                chunks=[(0, len(summary.encode()), embed(summary))],
                                model=MODEL,
                                metadata={"by": name, "token": lease.fencing_token},
                            ),
                            s.op_append(
                                "events", f"done-{task_id}-{lease.fencing_token}", {"task": task_id, "by": name}
                            ),
                            s.op_remember(f"m-{task_id}", name, "team", summary, model=MODEL, embedding=embed(summary)),
                            s.op_finish_task(task_id, name, lease.fencing_token, "completed", {"by": name}),
                        ]
                    )
                except ConflictError as e:
                    note(kind="lost", task=task_id, error=str(e))
                    continue
                except Exception as e:  # noqa: BLE001
                    note(kind="error", op="finish", task=task_id, error=f"{type(e).__name__}: {e}")
                    time.sleep(0.2)
                    continue
                note(kind="finish", task=task_id, ms=(time.perf_counter() - t1) * 1000)
                done.add(task_id)
                worked += 1
            if worked == 0:
                # Nothing leasable: the rest are leased by others, or finished.
                for task_id in [i for i in ids if i not in done]:
                    try:
                        state = s.task(task_id)
                    except Exception as e:  # noqa: BLE001
                        note(kind="error", op="task_get", task=task_id, error=f"{type(e).__name__}: {e}")
                        continue
                    if state is not None and state.status == "completed":
                        done.add(task_id)
                time.sleep(0.3)
    note(kind="exit")
    log.close()


# --- the driver ---------------------------------------------------------------


class Group:
    def __init__(self, exe: str, folder: Path, nodes: int = 3) -> None:
        self.p = subprocess.Popen(  # noqa: S603 - our own pilot_node build
            [exe, str(folder), str(nodes)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
        )
        assert self.p.stdout is not None
        self.ready: dict[str, Any] = json.loads(self.p.stdout.readline())

    def command(self, line: str) -> dict[str, Any]:
        assert self.p.stdin is not None and self.p.stdout is not None
        self.p.stdin.write(line + "\n")
        self.p.stdin.flush()
        answer: dict[str, Any] = json.loads(self.p.stdout.readline())
        return answer

    def close(self) -> None:
        assert self.p.stdin is not None and self.p.stdout is not None
        self.p.stdin.close()
        self.p.wait(timeout=60)
        self.p.stdout.close()


def percentile(xs: list[float], q: float) -> float:
    if not xs:
        return float("nan")
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * len(xs)))]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("pilot_node")
    ap.add_argument("--agents", type=int, default=4)
    ap.add_argument("--tasks", type=int, default=300)
    ap.add_argument("--kills", type=int, default=3, help="times the leader is stopped (and started again)")
    ap.add_argument("--out", type=Path)
    args = ap.parse_args()

    scratch = Path(tempfile.mkdtemp(prefix="driply-cluster-pilot-"))
    group = Group(args.pilot_node, scratch / "group")
    ready = group.ready
    ids = [f"task-{i:04}" for i in range(args.tasks)]
    summary: dict[str, Any] = {"agents": args.agents, "tasks": args.tasks}
    try:
        with connect(ready) as s:
            for start in range(0, len(ids), 100):
                s.execute(
                    [s.op_create_task(i, {"text": task_text(int(i.split("-")[1]))}) for i in ids[start : start + 100]]
                )

        logs = [scratch / f"agent-{a}.jsonl" for a in range(args.agents)]
        ctx = mp.get_context("spawn")
        procs = [
            ctx.Process(
                target=agent, args=(ready, f"agent-{a}", ids, a, str(logs[a]), 5 if a == 0 else -1), daemon=True
            )
            for a in range(args.agents)
        ]
        began = time.time()
        for p in procs:
            p.start()

        # Chaos: stop the leader, leave the group on two nodes for a while, start it
        # again; and kill one agent outright in the middle.
        kills: list[dict[str, Any]] = []
        killed_agent = None
        time.sleep(2.0)
        for k in range(args.kills):
            leader = group.command("leader")["leader"]
            stopped_at = time.time()
            group.command(f"stop {leader}")
            elected = None
            while time.time() - stopped_at < 30:
                now_leader = group.command("leader")["leader"]
                if now_leader and now_leader != leader:
                    elected = time.time() - stopped_at
                    break
                time.sleep(0.05)
            kills.append({"stopped": leader, "at_s": round(stopped_at - began, 2), "new_leader_after_s": elected})
            if k == 0 and len(procs) > 1:
                procs[-1].kill()
                killed_agent = {"agent": f"agent-{len(procs) - 1}", "at_s": round(time.time() - began, 2)}
            time.sleep(2.5)
            group.command(f"start {leader}")
            time.sleep(1.5)

        for p in procs:
            p.join(timeout=600)
        elapsed = time.time() - began
        summary["elapsed_s"] = round(elapsed, 1)
        summary["leader_stops"] = kills
        summary["killed_agent"] = killed_agent

        # What the agents saw.
        events = [json.loads(line) for f in logs if f.exists() for line in f.read_text(encoding="utf-8").splitlines()]
        finishes = [e for e in events if e["kind"] == "finish"]
        leases = [e for e in events if e["kind"] == "lease"]
        errors = [e for e in events if e["kind"] == "error"]
        summary["leases"] = len(leases)
        summary["leases_lost_before_finish"] = sum(e["kind"] == "lost" for e in events)
        summary["finishes"] = len(finishes)
        leased_by_task: dict[str, int] = {}
        for e in leases:
            leased_by_task[e["task"]] = leased_by_task.get(e["task"], 0) + 1
        summary["tasks_leased_more_than_once"] = sum(n > 1 for n in leased_by_task.values())
        stalled = [e["task"] for e in events if e["kind"] == "stall"]
        lost = {e["task"] for e in events if e["kind"] == "lost"}
        summary["stalled_task_refused"] = bool(stalled) and all(t in lost for t in stalled)
        summary["errors_seen_by_agents"] = len(errors)
        summary["error_samples"] = [e["error"] for e in errors[:5]]
        fin_ms = [e["ms"] for e in finishes]
        lease_ms = [e["ms"] for e in leases]
        summary["finish_command_ms"] = {
            "p50": round(statistics.median(fin_ms), 1) if fin_ms else None,
            "p99": round(percentile(fin_ms, 0.99), 1),
            "max": round(max(fin_ms), 1) if fin_ms else None,
        }
        summary["lease_ms"] = {
            "p50": round(statistics.median(lease_ms), 1) if lease_ms else None,
            "max": round(max(lease_ms), 1) if lease_ms else None,
        }
        summary["tasks_per_s"] = round(len(ids) / elapsed, 1)

        # What the group holds.
        with connect(ready, "reader") as r:
            states = {i: r.task(i) for i in ids}
            not_done = [i for i, t in states.items() if t is None or t.status != "completed"]
            results: dict[str, Any] = {}
            after = ""
            while True:
                page, more = r.scan("results", after=after, limit=100)
                for rec in page:
                    results[rec.id] = rec.value
                if not more or not page:
                    break
                after = page[-1].id
            mismatched = [
                i
                for i in ids
                if i not in results
                or states[i] is None
                or results[i]["meta"]["by"] != (states[i].outcome or {}).get("by")
            ]
            found = {h.id for h in r.search_all(["results"], text="summarise report", page=100)}
            recalled = r.recall("team", vector=embed(task_text(7)), model=MODEL, limit=5)
        summary["tasks_not_completed"] = len(not_done)
        summary["result_documents"] = len(results)
        summary["results_not_by_the_finisher"] = len(mismatched)
        summary["results_found_by_search"] = len(found & set(ids))
        summary["memories_recalled"] = len(recalled)
        ok = (
            not not_done
            and len(results) == len(ids)
            and not mismatched
            and len(found & set(ids)) == len(ids)
            and recalled
            and not errors
            and summary["stalled_task_refused"]
        )
        summary["ok"] = bool(ok)
    finally:
        group.close()
        shutil.rmtree(scratch, ignore_errors=True)

    text = json.dumps(summary, indent=2)
    print(text)
    if args.out:
        args.out.write_text(text + "\n", encoding="utf-8")
    return 0 if summary.get("ok") else 1


if __name__ == "__main__":
    sys.exit(main())
