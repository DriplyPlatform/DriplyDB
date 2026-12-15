"""Tests of the Python SDK against the locally built native library."""

import math
import threading
import time

import pytest

import driply

FAST_KDF = {"memory_kib": 64, "iterations": 1, "parallelism": 1}


def test_library_loads_and_versions_match():
    assert driply.ABI_VERSION == 1
    assert driply.library_version().startswith("0.")


# --- records -----------------------------------------------------------------


def test_put_get_delete(db):
    assert db.put("people", "ada", {"name": "Ada", "age": 36}) == 1
    assert db.put("people", "ada", {"name": "Ada", "age": 37}) == 2
    assert db.get("people", "ada") == driply.Record("ada", 2, {"name": "Ada", "age": 37})
    assert db.get("people", "nobody") is None
    assert db.get("no_such_collection", "x") is None
    assert db.delete("people", "ada") is True
    assert db.delete("people", "ada") is False


def test_every_value_type_round_trips(db):
    value = {
        "none": None,
        "bool": True,
        "int": -(2**63),
        "big": 2**63 - 1,
        "float": 1.5,
        "whole_float": 2.0,
        "text": "héllo 😀 \"quoted\"",
        "bytes": b"\x00\xff\x10",
        "empty_bytes": b"",
        "list": [1, [2, {"k": []}]],
        "inf": float("-inf"),
        "empty": {},
    }
    db.put("c", "v", value)
    got = db.get("c", "v").value
    assert got == value
    assert isinstance(got["whole_float"], float) and isinstance(got["int"], int)
    assert isinstance(got["bytes"], bytes)
    db.put("c", "nan", float("nan"))
    assert math.isnan(db.get("c", "nan").value)
    db.put("c", "tuple", (1, 2))
    assert db.get("c", "tuple").value == [1, 2]


@pytest.mark.parametrize("bad", [2**63, -(2**63) - 1, {1: "x"}, object(), {"a": {3, 4}}])
def test_values_that_cannot_be_stored_are_refused_before_anything_is_written(db, bad):
    with pytest.raises(driply.InvalidInputError):
        db.put("c", "k", bad)
    assert db.get("c", "k") is None


def test_compare_and_set(db):
    assert db.put("c", "k", 1, expected_version=0) == 1
    assert db.put("c", "k", 2, expected_version=1) == 2
    with pytest.raises(driply.ConflictError) as e:
        db.put("c", "k", 3, expected_version=1)
    assert e.value.code == "conflict" and "version 2" in e.value.message
    assert db.get("c", "k").value == 2


def test_scan_and_iterate(db):
    with db.transaction() as tx:
        for i in range(25):
            tx.put("c", f"k{i:02}", i)
    assert [r.id for r in db.scan("c", limit=3)] == ["k00", "k01", "k02"]
    assert [r.id for r in db.scan("c", after="k22")] == ["k23", "k24"]
    assert [r.value for r in db.records("c", page_size=7)] == list(range(25))
    assert db.scan("missing") == []


def test_query_with_parameters(db):
    db.put("people", "ada", {"name": "Ada", "age": 36, "city": "London"})
    db.put("people", "bob", {"name": "Bob", "age": 25, "city": "Paris"})
    db.put("people", "cy", {"name": "Cy", "age": 41, "city": "London"})
    out = db.query(
        "from people | filter city == $city | filter age > $min | sort age desc | select name",
        {"city": "London", "min": 30},
    )
    assert out.rows == [driply.Row("cy", 1, {"name": "Cy"}), driply.Row("ada", 1, {"name": "Ada"})]
    assert out.count is None and out.scanned == 3
    assert db.query("from people | count").count == 3
    # Query-looking text in a parameter is only a value.
    assert db.query("from people | filter city == $c | count", {"c": "London | count"}).count == 0
    with pytest.raises(driply.InvalidInputError):
        db.query("frm people")
    with pytest.raises(driply.QuotaExhaustedError):
        db.query("from people | count", max_scan_rows=2)
    with pytest.raises(driply.UnauthorizedError):
        db.query("from people | count", allowed_collections=["other"])
    with pytest.raises(driply.CancelledError):
        db.query("from people | count", timeout_ms=0)


# --- transactions ------------------------------------------------------------


def test_transaction_commits_everything_together(db):
    db.put("accounts", "a", 100)
    db.put("accounts", "b", 0)
    with db.transaction() as tx:
        tx.put("accounts", "a", 60)
        tx.put("accounts", "b", 40)
        tx.append("ledger", "t1", {"moved": 40})
        assert tx.get("accounts", "b").value == 40  # sees its own writes
    assert db.get("accounts", "a").value == 60
    assert db.get("accounts", "b").value == 40
    assert [e.event_id for e in db.events("ledger")] == ["t1"]


def test_transaction_rolls_back_when_the_block_raises(db):
    db.put("accounts", "a", 100)
    with pytest.raises(RuntimeError):
        with db.transaction() as tx:
            tx.put("accounts", "a", 0)
            tx.put("accounts", "new", 1)
            raise RuntimeError("something went wrong half way")
    assert db.get("accounts", "a").value == 100
    assert db.get("accounts", "new") is None
    db.put("accounts", "a", 1)  # the writer is free again


def test_a_finished_transaction_cannot_be_used(db):
    tx = db.transaction()
    tx.put("c", "k", 1)
    tx.commit()
    with pytest.raises(driply.InvalidInputError):
        tx.put("c", "k", 2)
    with pytest.raises(driply.InvalidInputError):
        tx.commit()
    tx.abort()  # harmless
    assert db.get("c", "k").value == 1


def test_an_idle_transaction_is_cancelled(db):
    tx = db.transaction(idle_timeout_ms=50)
    tx.put("c", "k", 1)
    time.sleep(0.5)
    with pytest.raises(driply.CancelledError):
        tx.put("c", "k2", 2)
    with pytest.raises(driply.CancelledError):
        tx.commit()
    assert db.get("c", "k") is None


def test_close_is_refused_while_a_transaction_is_open(tmp_path):
    db = driply.open(tmp_path / "a.drip")
    tx = db.transaction()
    with pytest.raises(driply.ConflictError):
        db.close()
    tx.abort()
    db.close()


# --- streams, memory, agent state --------------------------------------------


def test_streams(db):
    assert db.append("log", "e1", {"n": 1}) == driply.Appended(1, False)
    assert db.append("log", "e2", {"n": 2}) == driply.Appended(2, False)
    assert db.append("log", "e1", {"n": "again"}) == driply.Appended(1, True)
    assert db.events("log") == [driply.Event(1, "e1", {"n": 1}), driply.Event(2, "e2", {"n": 2})]
    assert db.events("log", after=1) == [driply.Event(2, "e2", {"n": 2})]
    assert db.stream_head("log") == 2 and db.stream_head("nothing") == 0
    assert len(db.events("log", consumer="worker")) == 2
    assert db.ack("log", "worker", 1) == 1
    assert [e.seq for e in db.events("log", consumer="worker")] == [2]
    with pytest.raises(driply.InvalidInputError):
        db.ack("log", "worker", 99)


def test_memory_recall_respects_scope_and_forget(db):
    db.remember("m1", "The deploy runs every Friday at noon", owner_id="agent", scope="team", observed_at=1000)
    db.remember("m2", "Ada prefers tea", owner_id="agent", scope="team", observed_at=1000)
    db.remember("m3", "The deploy password hint is blue", owner_id="agent", scope="private")
    db.remember(
        "m4", "deploy freeze", owner_id="agent", scope="team", kind="working", expires_at=2000,
        confidence=0.9, source_refs=["ticket-7"],
    )
    m4 = db.memory("m4")
    assert (m4.kind, m4.confidence, m4.source_refs, m4.expires_at, m4.version) == ("working", 0.9, ["ticket-7"], 2000, 1)
    assert db.memory("nope") is None

    recalled = db.recall("when is the deploy", scope="team", now_ms=1500)
    ids = [hit.memory.memory_id for hit in recalled.hits]
    assert "m1" in ids and "m4" in ids and "m3" not in ids
    assert recalled.hits[0].score > 0 and recalled.scan_truncated is False
    assert [h.memory.memory_id for h in db.recall("deploy", scope="team", now_ms=2000).hits] == ["m1"]
    assert db.forget("m1") is True
    assert db.recall("deploy", scope="team", now_ms=2000).hits == []
    with pytest.raises(driply.InvalidInputError):
        db.remember("bad", "c", owner_id="o", scope="s", kind="imaginary")
    with pytest.raises(driply.InvalidInputError):
        db.remember("bad", "c", owner_id="o", scope="s", confidence=7.0)


def test_checkpoints(db):
    assert db.get_checkpoint("agent") is None
    assert db.checkpoint("agent", {"step": 1}) == 1
    with pytest.raises(driply.ConflictError):
        db.checkpoint("agent", {"step": 9})
    assert db.checkpoint("agent", {"step": 2}, expected_version=1) == 2
    assert db.get_checkpoint("agent") == driply.Checkpoint("agent", 2, {"step": 2})


def test_task_leases_and_fencing_tokens(db):
    task = db.create_task("job", {"send": "email"})
    assert (task.status, task.fencing_token, task.owner) == ("pending", 0, None)
    with pytest.raises(driply.ConflictError):
        db.create_task("job")
    a = db.lease_task("job", "worker-a", ttl_ms=1000, now_ms=10_000, intent="sending")
    with pytest.raises(driply.ConflictError):
        db.lease_task("job", "worker-b", ttl_ms=1000, now_ms=10_500)
    b = db.lease_task("job", "worker-b", ttl_ms=1000, now_ms=11_000)  # A's lease expired
    assert b.fencing_token > a.fencing_token and b.owner == "worker-b"
    with pytest.raises(driply.ConflictError):
        db.finish_task("job", a.fencing_token, "completed")  # stale token
    assert db.finish_task("job", b.fencing_token, "uncertain", "timeout").status == "uncertain"
    assert db.reconcile_task("job", "completed", "sent").status == "completed"
    assert db.get_task("job").outcome == "sent"
    assert db.get_task("none") is None


# --- database: info, backup, encryption, options ----------------------------


def test_info_and_backup(db, tmp_path):
    db.put("people", "ada", 1)
    db.append("log", "e", 1)
    info = db.info()
    assert (info.backend, info.encrypted, info.collections, info.streams) == ("redb", False, ["people"], ["log"])
    assert info.disk_bytes > 0
    copy = tmp_path / "copy.drip"
    assert db.backup(copy) > 0
    db.put("people", "bob", 2)
    with pytest.raises(driply.InvalidInputError):
        db.backup(copy)  # never overwrites
    with driply.open(copy) as restored:
        assert restored.get("people", "ada").value == 1
        assert restored.get("people", "bob") is None


def test_encryption_with_key_and_passphrase(tmp_path):
    key, path = bytes(range(32)), tmp_path / "secret.drip"
    with driply.open(path, key=key, kdf=FAST_KDF) as db:
        db.put("secrets", "k", "plaintext-marker-1234567890")
        assert db.info().encrypted is True
        db.backup(tmp_path / "pass.drip", passphrase="correct horse")
        db.backup(tmp_path / "plain.drip", plaintext=True)
    assert b"plaintext-marker-1234567890" not in path.read_bytes()
    assert b"plaintext-marker-1234567890" in (tmp_path / "plain.drip").read_bytes()
    with pytest.raises(driply.UnauthorizedError):
        driply.open(path, key=bytes(32))
    with pytest.raises(driply.DriplyError):
        driply.open(path)
    with pytest.raises(driply.InvalidInputError):
        driply.open(path, key=b"short")
    with pytest.raises(driply.InvalidInputError):
        driply.open(path, key=key, passphrase="both")
    with pytest.raises(driply.UnauthorizedError):
        driply.open(tmp_path / "pass.drip", passphrase="wrong horse")
    with driply.open(tmp_path / "pass.drip", passphrase="correct horse") as db:
        assert db.get("secrets", "k").value == "plaintext-marker-1234567890"


def test_options_and_error_mapping(tmp_path):
    path = tmp_path / "a.drip"
    with pytest.raises(driply.DriplyError):
        driply.open(path, create=False)
    with driply.open(path, workspace=5, quota_bytes=300, durability="durable", owner_only=True) as db:
        db.put("c", "small", 1)
        with pytest.raises(driply.QuotaExhaustedError) as e:
            db.put("c", "big", "x" * 400)
        assert e.value.code == "quota_exhausted"
        assert db.info().workspace == 5
    with pytest.raises(driply.UnauthorizedError):
        driply.open(path, workspace=6)
    with pytest.raises(driply.InvalidInputError):
        driply.open(tmp_path / "b.drip", backend="oracle")
    with pytest.raises(driply.InvalidInputError):
        driply.open(tmp_path / "b.drip", durability="maybe")
    junk = tmp_path / "junk.drip"
    junk.write_bytes(b"this is not a database")
    with pytest.raises(driply.CorruptionError):
        driply.open(junk)
    assert issubclass(driply.ConflictError, driply.DriplyError)


def test_data_survives_close_and_the_file_is_released(tmp_path):
    path = tmp_path / "a.drip"
    with driply.open(path) as db:
        db.put("c", "k", {"kept": True})
    assert db.closed
    with driply.open(path) as db:
        assert db.get("c", "k").value == {"kept": True}
    path.unlink()  # on Windows this fails if the library still held the file


# --- misuse ------------------------------------------------------------------


def test_use_after_close_raises_instead_of_crashing(tmp_path):
    db = driply.open(tmp_path / "a.drip")
    db.close()
    db.close()  # closing twice is fine
    for call in (
        lambda: db.put("c", "k", 1),
        lambda: db.get("c", "k"),
        lambda: db.query("from c"),
        lambda: db.info(),
        lambda: db.transaction(),
        lambda: db.backup(tmp_path / "b.drip"),
    ):
        with pytest.raises(driply.InvalidInputError):
            call()


@pytest.mark.parametrize(
    "call",
    [
        lambda db: db.put("bad name!", "k", 1),
        lambda db: db.put("c", "", 1),
        lambda db: db.put("c", "k" * 513, 1),
        lambda db: db.put("c", "a\x00b", 1),
        lambda db: db.put(None, "k", 1),
        lambda db: db.put("c", 5, 1),
        lambda db: db.put("c", "k", 1, expected_version=-1),
        lambda db: db.scan("c", limit=-1),
        lambda db: db.scan("c", limit=2**32),
        lambda db: db.events("s", after=2**64),
        lambda db: db.lease_task("t", "w", ttl_ms="soon"),
        lambda db: db.finish_task("t", 1, "done"),
        lambda db: db.put("c", "\ud800", 1),
    ],
)
def test_bad_arguments_raise_invalid_input(db, call):
    with pytest.raises((driply.InvalidInputError, UnicodeEncodeError)):
        call(db)


def test_many_threads_share_one_database(tmp_path):
    with driply.open(tmp_path / "a.drip", durability="nosync") as db:
        errors = []

        def work(w):
            try:
                for i in range(25):
                    db.put("c", f"w{w}-{i:02}", i)
                    assert db.get("c", f"w{w}-{i:02}").value == i
                with pytest.raises(driply.InvalidInputError):
                    db.put("bad name!", "k", 1)  # each thread sees its own error message
            except BaseException as e:  # noqa: BLE001 - reported below
                errors.append(e)

        threads = [threading.Thread(target=work, args=(w,)) for w in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert errors == []
        assert db.query("from c | count").count == 200


def test_a_transaction_can_be_used_from_another_thread(db):
    tx = db.transaction()
    tx.put("c", "a", 1)
    worker = threading.Thread(target=lambda: (tx.put("c", "b", 2), tx.commit()))
    worker.start()
    worker.join()
    assert db.get("c", "a").value == 1 and db.get("c", "b").value == 2
