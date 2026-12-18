"""Search indexes, search documents, embedded memories and fused recall (C ABI
minor version 2). The embeddings are made up here: the caller supplies them."""

import math

import pytest

import driply


def doc(id, text, acl, vector=None):
    chunks = [] if vector is None else [{"start": 0, "end": len(text), "vector": vector}]
    return {"id": id, "text": text, "acl": acl, "model": "toy", "chunks": chunks}


def remember(db, memory_id, content, observed_at, embedding=None):
    return db.remember(
        memory_id,
        content,
        owner_id="agent",
        scope="team",
        created_at=observed_at,
        observed_at=observed_at,
        embedding=embedding,
        embedding_model_id=None if embedding is None else "toy",
    )


def test_documents_are_indexed_from_the_change_feed_and_rechecked(db):
    db.put_document("docs", doc("a", "the deploy runbook", ["*"], [1.0, 0.0, 0.0]))
    revision = db.put_document("docs", doc("b", "a secret deploy plan", ["alice"], [0.0, 1.0, 0.0]))
    with db.transaction() as tx:
        tx.put_document("docs", doc("c", "lunch menu", ["*"], [0.0, 0.0, 1.0]))
    with db.open_search(collections=["docs"], vector={"model": "toy", "dimensions": 3}) as index:
        report = index.sync()
        assert report.upserts == 3 and report.lag.caught_up

        hits = index.search("deploy").hits
        assert sorted(h.id for h in hits) == ["a", "b"]
        assert next(h for h in hits if h.id == "b").document["revision"] == revision
        assert [h.id for h in index.search("deploy", principals=["bob"]).hits] == ["a"]

        near = index.search(vector=[0.0, 0.1, 1.0], limit=1).hits[0]
        assert (near.id, near.vector_rank, near.chunk) == ("c", 1, {"index": 0, "start": 0, "end": 10})

        # Deleted behind the index's back: the database recheck drops it at once.
        assert db.delete_document("docs", "a") is True
        result = index.search("runbook")
        assert result.hits == [] and result.lag.events_behind == 1
        assert index.sync().deletes == 1

        # Searching inside a transaction sees its uncommitted deletes.
        with db.transaction() as tx:
            tx.delete_document("docs", "b")
            assert index.search("deploy", within=tx).hits == []
            tx.abort()
        assert [h.id for h in index.search("deploy").hits] == ["b"]

        stored = db.document("docs", "b")
        assert stored["chunks"][0]["vector"] == [0.0, 1.0, 0.0] and stored["acl"] == ["alice"]
        assert db.document("docs", "a") is None

        status = index.status()
        assert status.storage == "memory"
        assert status.keyword.docs == 2 and status.vector.docs == 2
        assert status.keyword.searchable == status.head
        assert index.rebuild().rebuilt_parts == 2
    assert index.closed
    with pytest.raises(driply.InvalidInputError):
        index.search("x")


def test_an_index_on_an_encrypted_database_writes_only_sealed_snapshots(tmp_path):
    kdf = {"memory_kib": 64, "iterations": 1, "parallelism": 1}
    with driply.open(tmp_path / "secret.drip", passphrase="correct horse", kdf=kdf) as db:
        # The basic keyword index lives in memory only; the vector index writes
        # snapshots, which hold document ids (here the secret word) and vectors.
        db.put_document("docs", doc("uniquewordzebra", "uniquewordzebra in the ledger", ["*"], [0.5, 0.25]))
        with db.open_search(collections=["docs"], dir=tmp_path / "index", vector={"model": "toy", "dimensions": 2}) as index:
            index.sync()
            assert index.status().storage == "sealed"
            index.flush()
    files = [p for p in (tmp_path / "index").rglob("*") if p.is_file()]
    assert files
    for p in files:
        assert b"uniquewordzebra" not in p.read_bytes(), p


def test_embedded_memories_are_recalled_by_meaning_recency_and_words(db):
    remember(db, "deploy", "deploys happen on fridays", 1000, [1.0, 0.0])
    remember(db, "lunch", "lunch is at noon", 2000, [0.0, 1.0])
    remember(db, "plain", "a memory without an embedding", 3000)
    with db.open_search(memory={"model": "toy", "dimensions": 2}) as index:
        index.sync()
        by_meaning = db.recall("", scope="team", limit=1, now_ms=5000, vector=[0.9, 0.1], index=index)
        assert by_meaning.hits[0].memory.memory_id == "deploy"
        assert by_meaning.ranks[0]["vector"] == 1 and by_meaning.index_lag.caught_up

        recent = db.recall("", scope="team", recent=1, now_ms=5000)
        assert [h.memory.memory_id for h in recent.hits] == ["plain"]
        assert recent.ranks[0]["recent"] == 1 and recent.index_lag is None

        words = db.recall("lunch", scope="team", now_ms=5000)
        assert words.hits[0].memory.memory_id == "lunch" and words.ranks[0]["keyword"] == 1

        ctx = db.context("noon", scope="team", budget_tokens=1000, now_ms=5000, vector=[1.0, 0.0], index=index, recent=3)
        assert sorted(i.memory_id for i in ctx.items) == ["deploy", "lunch", "plain"]
        assert ctx.estimated_tokens_used <= ctx.budget_tokens and ctx.index_lag.caught_up
        assert [i.memory_id for i in db.context("noon", scope="team", budget_tokens=1000, now_ms=5000).items] == ["lunch"]

        assert db.forget("deploy")
        gone = db.recall("", scope="team", now_ms=5000, vector=[1.0, 0.0], index=index)
        assert "deploy" not in [h.memory.memory_id for h in gone.hits]


@pytest.mark.parametrize(
    "config",
    [
        {},
        {"collections": []},
        {"collections": ["bad name"]},
        {"collections": ["_search_meta"]},
        {"collections": ["docs"], "keyword": "tantivy"},
        {"collections": ["docs"], "keyword": "none"},
        {"collections": ["docs"], "vector": {"model": "m"}},
        {"collections": ["docs"], "vector": {"model": "m", "dimensions": 0}},
        {"memory": {"model": "m", "dimensions": 2}, "collections": ["docs"]},
        {"collections": ["docs"], "batch_size": 0},
        {"collections": ["docs"], "name": ""},
        {"collections": ["docs"], "enable_change_feed": False},
    ],
)
def test_bad_search_configurations_are_refused(db, config):
    with pytest.raises(driply.InvalidInputError):
        db.open_search(**config)


def test_bad_requests_documents_and_vectors_are_refused(db, tmp_path):
    with db.open_search(collections=["docs"], vector={"model": "m", "dimensions": 2}) as index:
        bad_calls = [
            lambda: index.search(),
            lambda: index.search(vector=[1.0, math.nan]),
            lambda: index.search(vector="1,2"),
            lambda: index.search("x", limit=-1),
            lambda: db.put_document("docs", {"text": "no id"}),
            lambda: db.put_document("docs", {"id": "x", "chunks": [{"start": 0, "end": 1}]}),
            lambda: db.put_document("docs", {"id": "x", "chunks": [{"start": 0, "end": 1, "vector": [math.inf]}]}),
            lambda: db.put_document("docs", {"id": "x", "colour": 1}),
            lambda: db.put_document("docs", "not a mapping"),
            lambda: db.document("docs", 7),
            lambda: db.remember("m", "c", owner_id="o", scope="s", embedding=[1.0, math.nan], embedding_model_id="m"),
            lambda: db.remember("m", "c", owner_id="o", scope="s", embedding=[1.0, 0.0]),  # no model named
            lambda: db.recall("x", scope="s", vector=[1.0, 0.0]),  # a vector but no index
            lambda: db.recall("x", scope="s", index=index),  # an index but no vector
            lambda: db.recall("x", scope="s", index="not an index", vector=[1.0]),
            lambda: db.recall("x", scope="s", recent=-1),
            lambda: db.context("x", scope="s", budget_tokens=-1),
        ]
        for call in bad_calls:
            with pytest.raises(driply.InvalidInputError):
                call()
        # An index of another database handle is refused.
        with driply.open(tmp_path / "other.drip") as other:
            with pytest.raises(driply.InvalidInputError):
                other.recall("x", scope="s", vector=[1.0, 0.0], index=index)
