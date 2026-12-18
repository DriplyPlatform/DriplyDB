"""The public classes: :class:`Database`, :class:`Transaction` and the result types."""

from __future__ import annotations

import json
import os
from ctypes import byref, c_int32, c_uint64
from dataclasses import dataclass, field
from types import TracebackType
from typing import Any, Callable, Dict, Iterator, List, Mapping, Optional, Sequence, Type, Union

from . import _native as native
from ._admin import (
    ImportProgress,
    ImportReport,
    IndexInfo,
    IndexReport,
    import_options,
    index_infos,
    index_report,
    progress_from_json,
)
from ._search import (
    Context,
    SearchIndex,
    as_vector,
    context_value,
    document_json,
    open_search,
    recall_value,
    request_json,
)
from ._values import Value, decode, encode
from .errors import InvalidInputError

PathLike = Union[str, "os.PathLike[str]"]


@dataclass(frozen=True)
class Record:
    """A stored record. ``version`` starts at 1 and grows by one on every write."""

    id: str
    version: int
    value: Value


@dataclass(frozen=True)
class Row:
    """One row of a query result."""

    id: str
    version: int
    fields: Dict[str, Value]


@dataclass(frozen=True)
class QueryResult:
    rows: List[Row]
    #: Set when the query ends in ``count``; ``rows`` is then empty.
    count: Optional[int]
    #: Records read from storage to answer the query.
    scanned: int


@dataclass(frozen=True)
class Appended:
    seq: int
    #: True when the event ID was already in the stream; ``seq`` is the original's.
    duplicate: bool


@dataclass(frozen=True)
class Event:
    seq: int
    event_id: str
    payload: Value


@dataclass(frozen=True)
class Checkpoint:
    agent: str
    version: int
    payload: Value


@dataclass(frozen=True)
class Task:
    id: str
    version: int
    #: "pending", "leased", "completed", "failed" or "uncertain".
    status: str
    #: Token of the most recent lease; pass it to :meth:`finish_task`.
    fencing_token: int
    owner: Optional[str]
    lease_expires_ms: int
    payload: Value
    intent: Value
    outcome: Value


@dataclass(frozen=True)
class Memory:
    memory_id: str
    owner_id: str
    scope: str
    kind: str
    content: str
    content_ref: Optional[str]
    created_at: int
    observed_at: int
    expires_at: Optional[int]
    source_refs: List[str]
    confidence: float
    verification_status: str
    embedding_model_id: Optional[str]
    version: int


@dataclass(frozen=True)
class Hit:
    memory: Memory
    #: Relevance; 0 when the query had no searchable words.
    score: float


@dataclass(frozen=True)
class Recall:
    hits: List[Hit]
    scanned: int
    #: True when there were too many memories to examine them all.
    scan_truncated: bool
    #: One entry per hit, in the same order: its 1-based rank in each candidate
    #: list (``{"keyword", "vector", "recent"}``, None where it was not found).
    ranks: List[Dict[str, Optional[int]]] = field(default_factory=list)
    #: How far behind the database the vector index was; None when none was searched.
    index_lag: Optional[Any] = None


@dataclass(frozen=True)
class Info:
    format_version: int
    backend: str
    workspace: int
    catalog_version: int
    logical_bytes: int
    disk_bytes: int
    encrypted: bool
    collections: List[str]
    streams: List[str]


def _key_args(key: Optional[bytes], passphrase: Optional[str]) -> "tuple[int, native.Str]":
    if key is not None and passphrase is not None:
        raise InvalidInputError("give either key or passphrase, not both")
    if key is not None:
        if not isinstance(key, (bytes, bytearray)) or len(key) != 32:
            raise InvalidInputError("key must be exactly 32 bytes")
        return native.KEY_RAW, native.raw(bytes(key))
    if passphrase is not None:
        if not isinstance(passphrase, str) or not passphrase:
            raise InvalidInputError("passphrase must be a non-empty string")
        return native.KEY_PASSPHRASE, native.text(passphrase)
    return native.KEY_NONE, native.ABSENT


def _uint(what: str, value: Any, bits: int = 64) -> int:
    """Check a number before ctypes sees it: ctypes would silently wrap -1 or 2**64."""
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value < 2**bits:
        raise InvalidInputError(f"{what} must be an integer from 0 to 2**{bits} - 1, got {value!r}")
    return value


def _name(what: str, value: Any) -> native.Str:
    if not isinstance(value, str):
        raise InvalidInputError(f"{what} must be a string, got {type(value).__name__}")
    return native.text(value)


def _query_args(
    text: str,
    params: Optional[Mapping[str, Value]],
    max_scan_rows: Optional[int],
    timeout_ms: Optional[int],
    allowed_collections: Optional[Sequence[str]],
) -> "tuple[native.Str, native.Str, native.Str]":
    """The query, params and options arguments shared by ``driply_query`` and ``driply_explain``."""
    options: Dict[str, Any] = {}
    if max_scan_rows is not None:
        options["max_scan_rows"] = max_scan_rows
    if timeout_ms is not None:
        options["timeout_ms"] = timeout_ms
    if allowed_collections is not None:
        options["allowed_collections"] = list(allowed_collections)
    return (
        _name("query", text),
        native.text(encode(dict(params)) if params else None),
        native.text(json.dumps(options) if options else None),
    )


def _index_handle(index: Optional[SearchIndex]) -> int:
    if index is None:
        return 0
    if not isinstance(index, SearchIndex):
        raise InvalidInputError(f"index must be a SearchIndex, got {type(index).__name__}")
    return index._handle


def _memory_request(
    query: str, scope: str, now_ms: Optional[int], vector: Optional[Sequence[float]], recent: int, **extra: Any
) -> native.Str:
    if not isinstance(query, str):
        raise InvalidInputError(f"query must be a string, got {type(query).__name__}")
    if not isinstance(scope, str):
        raise InvalidInputError(f"scope must be a string, got {type(scope).__name__}")
    return request_json(
        "request",
        {
            "query": query,
            "scope": scope,
            "now_ms": None if now_ms is None else _uint("now_ms", now_ms),
            "vector": None if vector is None else as_vector("vector", vector),
            "recent": _uint("recent", recent) or None,
            **extra,
        },
    )


class _Operations:
    """Data operations shared by :class:`Database` (each call is its own
    transaction) and :class:`Transaction` (calls are applied together on commit)."""

    _handle: int

    # --- records ---

    def put(self, collection: str, id: str, value: Value, *, expected_version: Optional[int] = None) -> int:
        """Insert or replace a record and return its new version.

        With ``expected_version`` this is a compare-and-set: it only succeeds if
        the record is at that version (0 means "must not exist yet") and raises
        :class:`ConflictError` otherwise.
        """
        out = c_uint64(0)
        args = (_name("collection", collection), _name("id", id))
        if expected_version is None:
            native.call("driply_put", self._handle, *args, native.text(encode(value)), byref(out))
        else:
            native.call("driply_put_if", self._handle, *args, _uint("expected_version", expected_version), native.text(encode(value)), byref(out))
        return out.value

    def get(self, collection: str, id: str) -> Optional[Record]:
        """The record, or ``None`` if there is none."""
        data = native.call_json("driply_get", self._handle, _name("collection", collection), _name("id", id), found=True)
        return None if data is None else Record(**decode(data))

    def delete(self, collection: str, id: str) -> bool:
        """Delete a record. Returns whether it existed."""
        existed = c_int32(0)
        native.call("driply_delete", self._handle, _name("collection", collection), _name("id", id), byref(existed))
        return bool(existed.value)

    def scan(self, collection: str, *, after: Optional[str] = None, limit: int = 100) -> List[Record]:
        """Up to ``limit`` records in ID order, starting after the ID ``after``."""
        data = native.call_json("driply_scan", self._handle, _name("collection", collection), native.text(after), _uint("limit", limit, 32))
        return [Record(**r) for r in decode(data or b"{}").get("records", [])]

    def records(self, collection: str, *, page_size: int = 500) -> Iterator[Record]:
        """Every record of a collection in ID order, fetched page by page."""
        after: Optional[str] = None
        while True:
            page = self.scan(collection, after=after, limit=page_size)
            yield from page
            if len(page) < page_size:
                return
            after = page[-1].id

    def query(
        self,
        text: str,
        params: Optional[Mapping[str, Value]] = None,
        *,
        max_scan_rows: Optional[int] = None,
        timeout_ms: Optional[int] = None,
        allowed_collections: Optional[Sequence[str]] = None,
    ) -> QueryResult:
        """Run a DriplyQL query, for example
        ``db.query("from people | filter age > $min | sort age desc", {"min": 30})``.

        Put user input in ``params``; it is bound as values and never becomes part
        of the query text.
        """
        data = native.call_json("driply_query", self._handle, *_query_args(text, params, max_scan_rows, timeout_ms, allowed_collections))
        out = decode(data or b"{}")
        return QueryResult([Row(**row) for row in out["rows"]], out["count"], out["scanned"])

    def explain(
        self,
        text: str,
        params: Optional[Mapping[str, Value]] = None,
        *,
        max_scan_rows: Optional[int] = None,
        allowed_collections: Optional[Sequence[str]] = None,
    ) -> str:
        """How :meth:`query` would run ``text``, without running it: the access path
        (point lookup, ordered scan, or which index) and a worst-case read bound.
        Meant for people; the wording may change between versions."""
        data = native.call_json("driply_explain", self._handle, *_query_args(text, params, max_scan_rows, None, allowed_collections))
        return str(json.loads(data or b"{}").get("plan", ""))

    # --- secondary indexes (reads) ---

    def indexes(self, collection: Optional[str] = None) -> List[IndexInfo]:
        """The secondary indexes of ``collection``, or of every collection."""
        name = native.ABSENT if collection is None else _name("collection", collection)
        return index_infos(native.call_json("driply_index_list", self._handle, name))

    def verify_indexes(self, collection: Optional[str] = None) -> IndexReport:
        """Check indexes against their records (of ``collection``, or of every
        collection) in one snapshot. Reads every record checked. Problems are
        reported in the result (``ok`` is False), not raised."""
        name = native.ABSENT if collection is None else _name("collection", collection)
        return index_report(native.call_json("driply_index_verify", self._handle, name))

    # --- streams ---

    def append(self, stream: str, event_id: str, payload: Value) -> Appended:
        """Append an event. Appending an ``event_id`` already in the stream changes
        nothing and reports the original event's sequence number."""
        seq, duplicate = c_uint64(0), c_int32(0)
        native.call(
            "driply_stream_append",
            self._handle,
            _name("stream", stream),
            _name("event_id", event_id),
            native.text(encode(payload)),
            byref(seq),
            byref(duplicate),
        )
        return Appended(seq.value, bool(duplicate.value))

    def events(self, stream: str, *, after: int = 0, limit: int = 100, consumer: Optional[str] = None) -> List[Event]:
        """Events with a sequence number above ``after``, oldest first. With
        ``consumer``, the events that consumer has not acknowledged yet."""
        data = native.call_json(
            "driply_stream_read", self._handle, _name("stream", stream), native.text(consumer), _uint("after", after), _uint("limit", limit, 32)
        )
        return [Event(**e) for e in decode(data or b"{}").get("events", [])]

    def stream_head(self, stream: str) -> int:
        """Sequence number of the newest event; 0 for an empty or unknown stream."""
        data = native.call_json("driply_stream_read", self._handle, _name("stream", stream), native.ABSENT, 0, 0)
        return int(decode(data or b"{}").get("head", 0))

    def ack(self, stream: str, consumer: str, seq: int) -> int:
        """Record that ``consumer`` processed the stream up to ``seq``. Returns the
        stored offset, which never moves backwards."""
        offset = c_uint64(0)
        native.call(
            "driply_stream_ack", self._handle, _name("stream", stream), _name("consumer", consumer), _uint("seq", seq), byref(offset)
        )
        return offset.value

    # --- memory ---

    def remember(
        self,
        memory_id: str,
        content: str,
        *,
        embedding: Optional[Sequence[float]] = None,
        owner_id: str,
        scope: str,
        kind: str = "semantic",
        content_ref: Optional[str] = None,
        created_at: Optional[int] = None,
        observed_at: Optional[int] = None,
        expires_at: Optional[int] = None,
        source_refs: Optional[Sequence[str]] = None,
        confidence: Optional[float] = None,
        verification_status: Optional[str] = None,
        embedding_model_id: Optional[str] = None,
    ) -> int:
        """Store or replace a memory and return its version. ``kind`` is one of
        working, episodic, semantic, procedural, shared, prospective. Times are
        milliseconds since 1970 and default to now.

        With ``embedding`` (computed by the caller with the model named in
        ``embedding_model_id``, which is then required) the memory is stored with
        it, and a memory search index of that model finds it by meaning."""
        record = {
            "memory_id": memory_id,
            "owner_id": owner_id,
            "scope": scope,
            "kind": kind,
            "content": content,
            "content_ref": content_ref,
            "created_at": created_at,
            "observed_at": observed_at,
            "expires_at": expires_at,
            "source_refs": None if source_refs is None else list(source_refs),
            "confidence": confidence,
            "verification_status": verification_status,
            "embedding_model_id": embedding_model_id,
        }
        try:
            text = json.dumps({k: v for k, v in record.items() if v is not None}, ensure_ascii=False, allow_nan=False)
        except (TypeError, ValueError) as e:
            raise InvalidInputError(f"memory record cannot be written as JSON: {e}") from e
        version = c_uint64(0)
        if embedding is None:
            native.call("driply_memory_put", self._handle, native.text(text), byref(version))
        else:
            vector = native.text(json.dumps(as_vector("embedding", embedding)))
            native.call("driply_memory_put_embedded", self._handle, native.text(text), vector, byref(version))
        return version.value

    def memory(self, memory_id: str) -> Optional[Memory]:
        data = native.call_json("driply_memory_get", self._handle, _name("memory_id", memory_id), found=True)
        return None if data is None else Memory(**decode(data))

    def forget(self, memory_id: str) -> bool:
        """Delete a memory; it can never be recalled afterwards. Returns whether it existed."""
        existed = c_int32(0)
        native.call("driply_memory_forget", self._handle, _name("memory_id", memory_id), byref(existed))
        return bool(existed.value)

    def recall(
        self,
        query: str,
        *,
        scope: str,
        limit: int = 10,
        now_ms: Optional[int] = None,
        vector: Optional[Sequence[float]] = None,
        index: Optional[SearchIndex] = None,
        recent: int = 0,
    ) -> Recall:
        """The memories in ``scope`` that best match the words of ``query``, best first.

        With ``vector`` and a memory ``index`` (see :meth:`Database.open_search`)
        memories are also found by meaning; with ``recent`` the newest memories
        are candidates too. The candidate lists are fused by rank."""
        if vector is not None or index is not None or recent:
            return self._recall_with(query, scope, limit, now_ms, vector, index, recent)
        data = native.call_json(
            "driply_memory_recall", self._handle, _name("query", query), _name("scope", scope), _uint("limit", limit, 32), _uint("now_ms", now_ms or 0)
        )
        out = decode(data or b"{}")
        hits = [Hit(Memory(**h["record"]), h["score"]) for h in out["hits"]]
        return Recall(hits, out["scanned"], out["scan_truncated"], **recall_value(out))

    def _recall_with(
        self,
        query: str,
        scope: str,
        limit: int,
        now_ms: Optional[int],
        vector: Optional[Sequence[float]],
        index: Optional[SearchIndex],
        recent: int,
    ) -> Recall:
        request = _memory_request(query, scope, now_ms, vector, recent, limit=limit)
        data = native.call_json("driply_memory_recall_with", self._handle, _index_handle(index), request)
        out = decode(data or b"{}")
        hits = [Hit(Memory(**h["record"]), h["score"]) for h in out["hits"]]
        return Recall(hits, out["scanned"], out["scan_truncated"], **recall_value(out))

    def context(
        self,
        query: str,
        *,
        scope: str,
        budget_tokens: int,
        max_items: Optional[int] = None,
        now_ms: Optional[int] = None,
        vector: Optional[Sequence[float]] = None,
        index: Optional[SearchIndex] = None,
        recent: int = 0,
    ) -> Context:
        """The memories of ``scope`` for a prompt: recalled as :meth:`recall` does,
        duplicates dropped, filled into ``budget_tokens`` (estimated) in rank order."""
        request = _memory_request(
            query, scope, now_ms, vector, recent, budget_tokens=_uint("budget_tokens", budget_tokens), max_items=max_items
        )
        data = native.call_json("driply_memory_context", self._handle, _index_handle(index), request)
        return context_value(decode(data or b"{}"))

    # --- search documents ---

    def put_document(self, collection: str, document: Mapping[str, Any]) -> int:
        """Store or replace a search document: ``{"id", "text", "acl", "uri", "hash",
        "lang", "text_ref", "fetched_at", "model", "chunks": [{"start", "end",
        "vector"}], "meta"}``. Search indexes of the collection pick it up from the
        change feed. Returns its revision (a fingerprint of its content)."""
        revision = c_uint64(0)
        native.call("driply_document_put", self._handle, _name("collection", collection), document_json(document), byref(revision))
        return revision.value

    def document(self, collection: str, id: str) -> Optional[Dict[str, Any]]:
        """A search document (chunk vectors included) with its revision, or None."""
        data = native.call_json(
            "driply_document_get", self._handle, _name("collection", collection), _name("id", id), found=True
        )
        return None if data is None else decode(data)

    def delete_document(self, collection: str, id: str) -> bool:
        existed = c_int32(0)
        native.call("driply_document_delete", self._handle, _name("collection", collection), _name("id", id), byref(existed))
        return bool(existed.value)

    # --- agent state ---

    def checkpoint(self, agent: str, payload: Value, *, expected_version: int = 0) -> int:
        """Save an agent's checkpoint if the stored one is at ``expected_version``
        (0 for "none yet"); :class:`ConflictError` otherwise. Returns the new version."""
        version = c_uint64(0)
        native.call(
            "driply_checkpoint_put",
            self._handle,
            _name("agent", agent),
            _uint("expected_version", expected_version),
            native.text(encode(payload)),
            byref(version),
        )
        return version.value

    def get_checkpoint(self, agent: str) -> Optional[Checkpoint]:
        data = native.call_json("driply_checkpoint_get", self._handle, _name("agent", agent), found=True)
        return None if data is None else Checkpoint(**decode(data))

    def create_task(self, id: str, payload: Value = None) -> Task:
        data = native.call_json("driply_task_create", self._handle, _name("id", id), native.text(encode(payload)))
        return Task(**decode(data or b"{}"))

    def get_task(self, id: str) -> Optional[Task]:
        data = native.call_json("driply_task_get", self._handle, _name("id", id), found=True)
        return None if data is None else Task(**decode(data))

    def lease_task(
        self, id: str, worker: str, *, ttl_ms: int, intent: Value = None, now_ms: Optional[int] = None
    ) -> Task:
        """Lease a task to ``worker`` for ``ttl_ms`` milliseconds. The returned task
        carries the ``fencing_token`` to present when finishing."""
        data = native.call_json(
            "driply_task_lease",
            self._handle,
            _name("id", id),
            _name("worker", worker),
            _uint("ttl_ms", ttl_ms),
            _uint("now_ms", now_ms or 0),
            native.text(encode(intent)),
        )
        return Task(**decode(data or b"{}"))

    def finish_task(self, id: str, fencing_token: int, status: str, outcome: Value = None) -> Task:
        """Record a leased task as "completed", "failed" or "uncertain". A stale
        ``fencing_token`` raises :class:`ConflictError`."""
        data = native.call_json(
            "driply_task_finish",
            self._handle,
            _name("id", id),
            _uint("fencing_token", fencing_token),
            _name("status", status),
            native.text(encode(outcome)),
        )
        return Task(**decode(data or b"{}"))

    def reconcile_task(self, id: str, status: str, outcome: Value = None) -> Task:
        """Settle an "uncertain" task as "pending", "completed" or "failed"."""
        data = native.call_json(
            "driply_task_reconcile", self._handle, _name("id", id), _name("status", status), native.text(encode(outcome))
        )
        return Task(**decode(data or b"{}"))


class Transaction(_Operations):
    """A write transaction. Use it through ``with db.transaction() as tx:``; the
    block's changes are committed together when it ends, or all discarded if it
    raises."""

    def __init__(self, handle: int) -> None:
        self._handle = handle
        self._done = False

    def commit(self) -> None:
        self._done = True
        native.call("driply_txn_commit", self._handle)

    def abort(self) -> None:
        """Discard the transaction's changes. Does nothing if it already ended."""
        if not self._done:
            self._done = True
            native.call("driply_txn_abort", self._handle)

    def __enter__(self) -> "Transaction":
        return self

    def __exit__(
        self, exc_type: Optional[Type[BaseException]], exc: Optional[BaseException], tb: Optional[TracebackType]
    ) -> None:
        if self._done:
            return
        if exc_type is None:
            self.commit()
        else:
            self._done = True
            try:
                native.call("driply_txn_abort", self._handle)
            except Exception:
                pass  # keep the original exception; a timed-out transaction is already rolled back

    def __del__(self) -> None:
        try:
            self.abort()
        except Exception:
            pass


class Database(_Operations):
    """An open DriplyDB database file. Create one with :func:`driply.open`."""

    def __init__(self, handle: int, path: str) -> None:
        self._handle = handle
        self._closed = False
        self.path = path

    def transaction(self, *, idle_timeout_ms: Optional[int] = None) -> Transaction:
        """Start a write transaction. Only one runs at a time; others wait. If the
        transaction is not used for ``idle_timeout_ms`` (default 60 seconds) it is
        rolled back and its calls raise :class:`CancelledError`."""
        handle = c_uint64(0)
        native.call("driply_txn_begin", self._handle, _uint("idle_timeout_ms", idle_timeout_ms or 0), byref(handle))
        return Transaction(handle.value)

    def info(self) -> Info:
        return Info(**decode(native.call_json("driply_info", self._handle) or b"{}"))

    def open_search(
        self,
        *,
        collections: Optional[Sequence[str]] = None,
        keyword: Optional[str] = None,
        vector: Optional[Mapping[str, Any]] = None,
        memory: Optional[Mapping[str, Any]] = None,
        name: Optional[str] = None,
        dir: Optional[PathLike] = None,
        feed_consumer: Optional[bool] = None,
        enable_change_feed: Optional[bool] = None,
        batch_size: Optional[int] = None,
    ) -> SearchIndex:
        """Open a search index that follows this database's change feed (turning
        the feed on). Give ``collections`` (with ``keyword`` "basic" or "none" and
        optionally ``vector={"model", "dimensions"}``) for search documents, or
        ``memory={"model", "dimensions"}`` for embedded memories. Without ``dir``
        the index lives in memory and is refilled on open; on an encrypted database
        its files are sealed. Call :meth:`SearchIndex.sync` before searching."""
        config = {
            "collections": None if collections is None else list(collections),
            "keyword": keyword,
            "vector": None if vector is None else dict(vector),
            "memory": None if memory is None else dict(memory),
            "name": name,
            "dir": None if dir is None else os.fspath(dir),
            "feed_consumer": feed_consumer,
            "enable_change_feed": enable_change_feed,
            "batch_size": batch_size,
        }
        return open_search(self._handle, self, config)

    def backup(
        self,
        dest: PathLike,
        *,
        key: Optional[bytes] = None,
        passphrase: Optional[str] = None,
        plaintext: bool = False,
    ) -> int:
        """Copy a consistent snapshot into a new database file at ``dest`` (which
        must not exist). By default the copy is protected like this database. Give
        ``key`` or ``passphrase`` to protect it differently, or ``plaintext=True``
        to write an unencrypted copy on purpose. Returns the number of entries copied."""
        pairs = c_uint64(0)
        dest_arg = native.text(os.fspath(dest))
        if key is None and passphrase is None and not plaintext:
            native.call("driply_backup", self._handle, dest_arg, byref(pairs))
        else:
            if plaintext and (key is not None or passphrase is not None):
                raise InvalidInputError("plaintext=True cannot be combined with a key or passphrase")
            kind, key_arg = _key_args(key, passphrase)
            native.call("driply_backup_with_key", self._handle, dest_arg, kind, key_arg, byref(pairs))
        return pairs.value

    # --- secondary indexes (changes) ---
    #
    # These take the database, not a transaction: they work in batches, each its
    # own transaction, so other writers get their turn in between.

    def create_index(
        self,
        collection: str,
        name: str,
        field: str,
        *,
        build: bool = True,
        reveal_values_in_encrypted_file: bool = False,
    ) -> None:
        """Create a secondary index called ``name`` on ``field`` of ``collection``
        and build it over the records already there; queries that filter or sort
        on ``field`` can then use it. :class:`ConflictError` if the name is taken or
        the field already has an index.

        ``build=False`` only declares it: writes maintain it from then on, but
        queries use it once :meth:`build_index` has finished it.

        On an encrypted database the index is refused unless
        ``reveal_values_in_encrypted_file=True``: an index stores the field's values
        (the first 64 bytes of long strings) where encryption does not reach, so
        anyone who can read the file can read them. Only say True for fields where
        that is acceptable.
        """
        if not isinstance(reveal_values_in_encrypted_file, bool) or not isinstance(build, bool):
            raise InvalidInputError("build and reveal_values_in_encrypted_file must be True or False")
        options: Dict[str, Any] = {}
        if not build:
            options["build"] = False
        if reveal_values_in_encrypted_file:
            options["reveal_values_in_encrypted_file"] = True
        native.call(
            "driply_index_create",
            self._handle,
            _name("collection", collection),
            _name("name", name),
            _name("field", field),
            native.text(json.dumps(options) if options else None),
        )

    def build_index(self, collection: str, name: str) -> None:
        """Finish building an index (after ``build=False``, or a build that was
        interrupted). Does nothing for an index that is ready."""
        native.call("driply_index_build", self._handle, _name("collection", collection), _name("name", name))

    def drop_index(self, collection: str, name: str) -> bool:
        """Remove an index and its entries. Returns whether it existed."""
        existed = c_int32(0)
        native.call("driply_index_drop", self._handle, _name("collection", collection), _name("name", name), byref(existed))
        return bool(existed.value)

    # --- data import ---

    def import_file(
        self,
        source: PathLike,
        collection: str,
        *,
        format: Optional[str] = None,
        id: Optional[str] = None,
        conflict: Optional[str] = None,
        job: Optional[str] = None,
        max_errors: Optional[int] = None,
        batch_rows: Optional[int] = None,
        batch_bytes: Optional[int] = None,
        max_record_bytes: Optional[int] = None,
        verify: Optional[bool] = None,
        restart: Optional[bool] = None,
        rejects_file: Optional[PathLike] = None,
        table: Optional[str] = None,
        delimiter: Optional[str] = None,
        header: Optional[bool] = None,
        infer_rows: Optional[int] = None,
        null_token: Optional[str] = None,
        types: Optional[Mapping[str, str]] = None,
        progress: Optional[Callable[[ImportProgress], None]] = None,
    ) -> ImportReport:
        """Import a file into ``collection``: JSON Lines, a JSON array, CSV, or (when
        the library has SQLite) a table of a SQLite file.

        ``format``: "jsonl", "json", "csv", "sqlite"; by default from the file
        extension. ``id``: where record IDs come from: "field:NAME", "row" (the row
        number), "pk" or "rowid" (SQLite); by default the field ``id`` (or the SQLite
        primary key). ``conflict``: what to do with an ID that already exists:
        "fail" (default), "skip" or "overwrite". ``max_errors``: how many bad rows
        to tolerate (default 0). CSV: ``delimiter``, ``header``, ``infer_rows``,
        ``null_token``; ``types`` maps column names to "string", "int", "float",
        "bool" or "json". ``table``: the SQLite table.

        Rows are committed in batches (``batch_rows``, ``batch_bytes``), each with
        the job's checkpoint. If the import stops (an error, a crash, the process
        killed), calling this again with the same arguments continues after the
        last committed batch, with no duplicates; ``restart=True`` starts over.
        Afterwards the source and the collection are read again and compared
        (``verify``, default on).

        ``progress`` is called after every committed batch with an
        :class:`ImportProgress`. It cannot stop the import; an exception it raises
        is re-raised once the import has finished.

        On failure the error raised has a ``report`` attribute: the
        :class:`ImportReport` of what was committed before it stopped (or None).
        """
        options = import_options(source, collection, dict(
            format=format, id=id, conflict=conflict, job=job, max_errors=max_errors, batch_rows=batch_rows,
            batch_bytes=batch_bytes, max_record_bytes=max_record_bytes, verify=verify, restart=restart,
            rejects_file=rejects_file, table=table, delimiter=delimiter, header=header, infer_rows=infer_rows,
            null_token=null_token, types=types,
        ))
        raised: List[BaseException] = []

        def receive(data: bytes) -> None:
            if progress is None or raised:
                return
            try:
                progress(progress_from_json(data))
            except BaseException as e:  # noqa: B902 - re-raised below, after the library returns
                raised.append(e)

        callback = native.progress_callback(receive) if progress is not None else native.NO_PROGRESS
        data, error = native.call_json_and_error("driply_import", self._handle, native.text(options), callback, None)
        report = ImportReport.from_json(data) if data else None
        if error is not None:
            error.report = report
            raise error
        if raised:
            raise raised[0]
        assert report is not None
        return report

    def import_dry_run(
        self,
        source: PathLike,
        collection: str,
        *,
        format: Optional[str] = None,
        id: Optional[str] = None,
        conflict: Optional[str] = None,
        job: Optional[str] = None,
        max_errors: Optional[int] = None,
        max_record_bytes: Optional[int] = None,
        table: Optional[str] = None,
        delimiter: Optional[str] = None,
        header: Optional[bool] = None,
        infer_rows: Optional[int] = None,
        null_token: Optional[str] = None,
        types: Optional[Mapping[str, str]] = None,
    ) -> ImportReport:
        """Read the whole source and report what :meth:`import_file` would do with
        the same arguments, writing nothing: rejected rows, IDs already taken
        (``conflicts``), the estimated size against this database's quota, and in
        ``would_fail`` the reasons the real import would stop (empty: it would not)."""
        options = import_options(source, collection, dict(
            format=format, id=id, conflict=conflict, job=job, max_errors=max_errors, max_record_bytes=max_record_bytes,
            table=table, delimiter=delimiter, header=header, infer_rows=infer_rows, null_token=null_token, types=types,
        ))
        data, error = native.call_json_and_error("driply_import_dry_run", self._handle, native.text(options))
        report = ImportReport.from_json(data) if data else None
        if error is not None:
            error.report = report
            raise error
        assert report is not None
        return report

    @property
    def closed(self) -> bool:
        return self._closed

    def close(self) -> None:
        """Close the file. Closing twice is fine. Raises :class:`ConflictError`
        while a transaction is still open."""
        if not self._closed:
            native.call("driply_close", self._handle)
            self._closed = True

    def __enter__(self) -> "Database":
        return self

    def __exit__(
        self, exc_type: Optional[Type[BaseException]], exc: Optional[BaseException], tb: Optional[TracebackType]
    ) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    def __repr__(self) -> str:
        return f"<driply.Database {self.path!r}{' (closed)' if self._closed else ''}>"


def open(
    path: PathLike,
    *,
    key: Optional[bytes] = None,
    passphrase: Optional[str] = None,
    create: Optional[bool] = None,
    backend: Optional[str] = None,
    durability: Optional[str] = None,
    owner_only: Optional[bool] = None,
    workspace: Optional[int] = None,
    quota_bytes: Optional[int] = None,
    cache_bytes: Optional[int] = None,
    verify_on_open: Optional[bool] = None,
    kdf: Optional[Mapping[str, int]] = None,
) -> Database:
    """Open or create a database file.

    ``key`` (32 bytes) or ``passphrase`` turns on encryption at rest. ``backend``
    is "redb" (default) for a new file. ``durability`` is "durable" (default) or
    "nosync". ``owner_only`` (default true) creates files only their owner can
    read. Anything left as ``None`` uses the engine's default.
    """
    options = {
        "create": create,
        "backend": backend,
        "durability": durability,
        "owner_only": owner_only,
        "workspace": workspace,
        "quota_bytes": quota_bytes,
        "cache_bytes": cache_bytes,
        "verify_on_open": verify_on_open,
        "kdf": None if kdf is None else dict(kdf),
    }
    options = {k: v for k, v in options.items() if v is not None}
    kind, key_arg = _key_args(key, passphrase)
    handle = c_uint64(0)
    text_path = os.fspath(path)
    native.call(
        "driply_open",
        _name("path", text_path),
        native.text(json.dumps(options) if options else None),
        kind,
        key_arg,
        byref(handle),
    )
    return Database(handle.value, text_path)
