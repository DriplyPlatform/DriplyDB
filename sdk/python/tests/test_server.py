"""driply.server against a real driply-server (the pilot_node example).

Skipped unless DRIPLY_PILOT_NODE names the built example and grpcio is installed:

    cargo build -p driply-server --example pilot_node
    DRIPLY_PILOT_NODE=<target>/debug/examples/pilot_node(.exe) pytest tests/test_server.py
"""

from __future__ import annotations

import json
import math
import os
import subprocess
import time
from pathlib import Path
from typing import Any, Iterator

import pytest

grpc = pytest.importorskip("grpc")
pytest.importorskip("google.protobuf")

from driply.errors import ConflictError, InvalidInputError, UnauthorizedError  # noqa: E402
from driply.server import Server, decode_value, encode_value  # noqa: E402

EXE = os.environ.get("DRIPLY_PILOT_NODE")
pytestmark = pytest.mark.skipif(not EXE, reason="set DRIPLY_PILOT_NODE to the built pilot_node example")


@pytest.fixture(scope="module")
def node(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    folder = tmp_path_factory.mktemp("pilot-node") / "data"
    process = subprocess.Popen(
        [str(EXE), str(folder), "1", "3"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    )
    assert process.stdout is not None
    ready = json.loads(process.stdout.readline())
    yield ready
    assert process.stdin is not None
    process.stdin.close()
    process.wait(timeout=60)
    process.stdout.close()


def connect(node: dict[str, Any], token: str) -> Server:
    return Server(node["address"], node[token], ca_file=node["ca_file"], server_name=node["server_name"])


def unit(v: list[float]) -> list[float]:
    n = math.sqrt(sum(x * x for x in v))
    return [x / n for x in v]


def test_values_encode_as_driply_does() -> None:
    value = {"b": [1, -2.5, "สวัสดี", b"\x00\xff", None, True, False], "a": {"nested": [[]]}, "n": float("inf")}
    assert decode_value(encode_value(value)) == value
    # Keys are written in byte order, so equal values encode to equal bytes.
    assert encode_value({"b": 1, "a": 2}) == encode_value({"a": 2, "b": 1})
    with pytest.raises(InvalidInputError):
        encode_value({1: "not a string key"})
    with pytest.raises(InvalidInputError):
        encode_value(2**63)


def test_records_round_trip_and_conflicts_are_refused(node: dict[str, Any]) -> None:
    with connect(node, "writer") as s:
        value = {"text": "hello", "n": 3, "raw": b"\x01\x02", "list": [1.5, None]}
        v1 = s.put("notes", "a", value)
        record = s.get("notes", "a")
        assert record is not None and record.value == value and record.version == v1
        assert s.get("notes", "missing") is None
        with pytest.raises(ConflictError):
            s.put_if("notes", "a", v1 + 5, {"stale": True})
        s.put_if("notes", "a", v1, {"fresh": True})
        s.put("notes", "b", 2)
        records, more = s.scan("notes", limit=1)
        assert [r.id for r in records] == ["a"] and more
        assert s.append("log", "e1", {"x": 1}) == (1, False)
        assert s.append("log", "e1", {"x": 1})[1] is True  # the same event once
        assert s.delete("notes", "b") and not s.delete("notes", "b")
        # Several operations are one command: all or nothing.
        with pytest.raises(ConflictError):
            s.execute([s.op_put("notes", "c", 1), s.op_put_if("notes", "a", 999, 0)])
        assert s.get("notes", "c") is None
        assert s.info()["workspace"] == 3
    with connect(node, "reader") as r:
        assert r.get("notes", "a") is not None
        with pytest.raises(UnauthorizedError):
            r.put("notes", "z", 1)


def test_documents_are_searched_by_words_vector_and_access(node: dict[str, Any]) -> None:
    text = "การไฟฟ้าส่วนภูมิภาค ค่าไฟฟ้าสำหรับบ้านอยู่อาศัย. household electricity tariff."
    english = text.index("household")
    start = len(text[:english].encode("utf-8"))
    with connect(node, "writer") as s:
        s.put_document(
            "docs",
            "tariff",
            text,
            acl=["team"],
            chunks=[(0, start, unit([1, 0, 0, 0])), (start, len(text.encode("utf-8")), unit([0, 1, 0, 0]))],
            model="test-4",
            metadata={"file": "tariff.pdf"},
        )
        s.put_document("docs", "debt", "household debt rose again", acl=["*"], chunks=[(0, 25, unit([0, 0, 1, 0]))], model="test-4")

        words = s.search(["docs"], text="ค่าไฟฟ้า", principals=["team"])
        assert [h.id for h in words] == ["tariff"]
        assert words[0].record.value["meta"] == {"file": "tariff.pdf"}
        assert s.search(["docs"], text="ค่าไฟฟ้า", principals=["guest"]) == []

        near = s.search(["docs"], vector=unit([0.1, 1, 0, 0]), model="test-4", limit=2)
        assert near[0].id == "tariff" and near[0].chunk is not None
        assert near[0].passage == "household electricity tariff."
        # Another model's vectors are not compared with these.
        assert s.search(["docs"], vector=unit([0.1, 1, 0, 0]), model="other-4") == []

        both = s.search(["docs"], text="household", vector=unit([0, 0, 1, 0]), model="test-4")
        assert both[0].id == "debt" and both[0].keyword_rank and both[0].vector_rank

        s.delete("docs", "debt")
        assert [h.id for h in s.search(["docs"], text="household")] == ["tariff"]


def test_agents_lease_finish_and_remember(node: dict[str, Any]) -> None:
    with connect(node, "writer") as s:
        s.create_task("job-1", {"file": "report.pdf"})
        lease = s.lease_task("job-1", "agent-a", 60_000, intent="summarise")
        state = s.task("job-1")
        assert state is not None and state.status == "leased" and state.owner == "agent-a"
        assert state.payload == {"file": "report.pdf"} and state.intent == "summarise"
        with pytest.raises(ConflictError):  # someone else
            s.finish_task("job-1", "agent-b", lease.fencing_token, "completed")
        with pytest.raises(ConflictError):  # a stale token
            s.finish_task("job-1", "agent-a", lease.fencing_token - 1, "completed")
        s.finish_task("job-1", "agent-a", lease.fencing_token, "completed", {"pages": 3})
        done = s.task("job-1")
        assert done is not None and done.status == "completed" and done.outcome == {"pages": 3}
        assert s.task("job-2") is None

        s.checkpoint("agent-a", 0, {"step": 1})
        cp = s.get_checkpoint("agent-a")
        assert cp is not None and cp.value == {"step": 1}

        s.remember("m1", "agent-a", "user-7", "prefers answers in Thai", model="test-4", embedding=unit([1, 0, 0, 0]))
        s.remember("m2", "agent-a", "user-8", "prefers long answers", model="test-4", embedding=unit([1, 0, 0, 0]))
        expired = int(time.time() * 1000) - 1
        s.remember("m3", "agent-a", "user-7", "old", model="test-4", embedding=unit([1, 0, 0, 0]), expires_at_ms=expired)
        recalled = s.recall("user-7", vector=unit([1, 0.1, 0, 0]), model="test-4")
        assert [h.id for h in recalled] == ["m1"]
        assert recalled[0].record.value["content"] == "prefers answers in Thai"
        assert s.forget("m1")
        assert s.recall("user-7", vector=unit([1, 0, 0, 0]), model="test-4") == []


def test_a_search_kind_is_prepared_before_loading(node: dict[str, Any]) -> None:
    with connect(node, "reader") as s, pytest.raises(UnauthorizedError):
        s.prepare_search(["prepared"], model="test-4", dims=4)
    with connect(node, "writer") as s:
        with pytest.raises(InvalidInputError):
            s.prepare_search(["prepared"], words=False)
        assert s.prepare_search(["prepared"], model="test-4", dims=4)
        assert not s.prepare_search(["prepared"])  # covered by the kind above
        s.put_document("prepared", "a", "solar panel subsidy", acl=["*"], chunks=[(0, 19, unit([1, 0, 0, 0]))], model="test-4")
        assert [h.id for h in s.search(["prepared"], text="subsidy")] == ["a"]
        assert [h.id for h in s.search(["prepared"], vector=unit([1, 0, 0, 0]), model="test-4")] == ["a"]
        assert s.drop_search(["prepared"], model="test-4", dims=4)
        assert not s.drop_search(["prepared"], model="test-4", dims=4)


def test_the_descriptor_copy_is_shipped_with_the_package() -> None:
    assert (Path(__file__).parents[1] / "src" / "driply" / "server_api.binpb").stat().st_size > 1000


def test_search_pages_follow_one_another(node: dict[str, Any]) -> None:
    with connect(node, "writer") as s:
        for i in range(23):
            s.put_document("pages", f"p{i:02}", ("budget " * (i + 1)) + "filler")
        whole = [h.id for h in s.search(["pages"], text="budget", limit=23)]
        assert len(whole) == 23
        assert [h.id for h in s.search(["pages"], text="budget", limit=10, offset=10)] == whole[10:20]
        assert [h.id for h in s.search_all(["pages"], text="budget", page=10)] == whole
        assert s.search(["pages"], text="budget", offset=40) == []


def test_the_client_follows_the_leader_of_a_group(tmp_path: Path) -> None:
    process = subprocess.Popen(
        [str(EXE), str(tmp_path / "group"), "3"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    )
    assert process.stdin is not None and process.stdout is not None

    def command(line: str) -> dict[str, Any]:
        process.stdin.write(line + "\n")
        process.stdin.flush()
        return json.loads(process.stdout.readline())

    try:
        ready = json.loads(process.stdout.readline())
        nodes = {int(k): v for k, v in ready["addresses"].items()}
        follower = next(a for k, a in nodes.items() if k != ready["leader"])
        with Server(
            follower, ready["writer"], ca_file=ready["ca_file"], server_name=ready["server_name"], nodes=nodes
        ) as s:
            s.put("notes", "a", {"n": 1})  # sent on to the leader
            assert s.address == nodes[ready["leader"]]
            assert command(f"stop {ready['leader']}") == {"stopped": ready["leader"]}
            s.put("notes", "b", {"n": 2})  # the group elects another; the client finds it
            assert s.address != nodes[ready["leader"]]
            assert s.get("notes", "a") is not None and s.get("notes", "b") is not None
    finally:
        process.stdin.close()
        process.wait(timeout=60)
        process.stdout.close()
