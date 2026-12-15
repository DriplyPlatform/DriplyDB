"""The public classes: :class:`Database`, :class:`Transaction` and the result types."""

from __future__ import annotations

import json
import os
from ctypes import byref, c_int32, c_uint64
from dataclasses import dataclass
from types import TracebackType
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence, Type, Union

from . import _native as native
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
        options: Dict[str, Any] = {}
        if max_scan_rows is not None:
            options["max_scan_rows"] = max_scan_rows
        if timeout_ms is not None:
            options["timeout_ms"] = timeout_ms
        if allowed_collections is not None:
            options["allowed_collections"] = list(allowed_collections)
        data = native.call_json(
            "driply_query",
            self._handle,
            _name("query", text),
            native.text(encode(dict(params)) if params else None),
            native.text(json.dumps(options) if options else None),
        )
        out = decode(data or b"{}")
        return QueryResult([Row(**row) for row in out["rows"]], out["count"], out["scanned"])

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
        milliseconds since 1970 and default to now."""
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
        native.call("driply_memory_put", self._handle, native.text(text), byref(version))
        return version.value

    def memory(self, memory_id: str) -> Optional[Memory]:
        data = native.call_json("driply_memory_get", self._handle, _name("memory_id", memory_id), found=True)
        return None if data is None else Memory(**decode(data))

    def forget(self, memory_id: str) -> bool:
        """Delete a memory; it can never be recalled afterwards. Returns whether it existed."""
        existed = c_int32(0)
        native.call("driply_memory_forget", self._handle, _name("memory_id", memory_id), byref(existed))
        return bool(existed.value)

    def recall(self, query: str, *, scope: str, limit: int = 10, now_ms: Optional[int] = None) -> Recall:
        """The memories in ``scope`` that best match the words of ``query``, best first."""
        data = native.call_json(
            "driply_memory_recall", self._handle, _name("query", query), _name("scope", scope), _uint("limit", limit, 32), _uint("now_ms", now_ms or 0)
        )
        out = decode(data or b"{}")
        hits = [Hit(Memory(**h["record"]), h["score"]) for h in out["hits"]]
        return Recall(hits, out["scanned"], out["scan_truncated"])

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
