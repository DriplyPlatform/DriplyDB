"""A client for driply-server (milestone S1, a pilot: not for real data yet).

Pure Python: it needs ``grpcio`` and ``protobuf`` (``pip install "driply[server]"``), not
the native library. Several processes can share one database this way, where an embedded
database file opens in one process at a time.

    from driply.server import Server

    with Server("db.example:7443", token, ca_file="ca.pem") as s:
        s.put("notes", "a", {"text": "hello"})
        s.put_document("docs", "d1", "household debt rose", acl=["team"])
        hits = s.search(["docs"], text="household debt", principals=["team"])

Every write is one replicated command with a command ID, so a retry after a lost answer
returns the first result and applies nothing twice. Reads are linearizable: they see
every write acknowledged before them. Only the leader serves; another node answers
:class:`NotLeaderError` naming the leader.

Values are Driply values (None, bool, int, float, str, bytes, lists, dicts with string
keys), sent in Driply's own binary encoding.
"""

from __future__ import annotations

import math
import struct
import time
import uuid
from dataclasses import dataclass
from importlib import resources
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Sequence

from .errors import (
    CancelledError,
    ConflictError,
    CorruptionError,
    DriplyError,
    InternalError,
    InvalidInputError,
    QuotaExhaustedError,
    StorageIOError,
    UnauthorizedError,
)

__all__ = [
    "Server",
    "Record",
    "Hit",
    "TaskState",
    "Leased",
    "NotLeaderError",
    "UnavailableError",
    "encode_value",
    "decode_value",
]


class NotLeaderError(DriplyError):
    """This node does not lead the group. ``leader`` is the leading node's ID, when known."""

    code = "not_leader"

    def __init__(self, message: str, leader: int | None = None) -> None:
        super().__init__(message)
        self.leader = leader


class UnavailableError(DriplyError):
    """The server could not answer now (no leader yet, a lost connection): retry."""

    code = "unavailable"


_ERRORS: dict[str, type[DriplyError]] = {
    "conflict": ConflictError,
    "invalid_input": InvalidInputError,
    "unauthorized": UnauthorizedError,
    "quota_exhausted": QuotaExhaustedError,
    "corruption": CorruptionError,
    "io": StorageIOError,
    "cancelled": CancelledError,
    "unavailable": UnavailableError,
    "moved": UnavailableError,
}


# ---------------------------------------------------------------------------
# Driply's value encoding (driply-types, Value::encode)
# ---------------------------------------------------------------------------

_NULL, _FALSE, _TRUE, _INT, _FLOAT, _STR, _BYTES, _LIST, _MAP = range(9)
_MAX_DEPTH = 64


def encode_value(value: Any) -> bytes:
    """A Python value in Driply's binary encoding. Dict keys are written in byte order."""
    out = bytearray()
    _encode(value, out, 0)
    return bytes(out)


def _len(out: bytearray, n: int) -> None:
    if n > 0xFFFFFFFF:
        raise InvalidInputError("a value component exceeds 4 GiB")
    out += struct.pack("<I", n)


def _encode(v: Any, out: bytearray, depth: int) -> None:
    if depth > _MAX_DEPTH:
        raise InvalidInputError("value is nested too deeply (more than 64 levels)")
    if v is None:
        out.append(_NULL)
    elif v is True:
        out.append(_TRUE)
    elif v is False:
        out.append(_FALSE)
    elif isinstance(v, int):
        if not -(2**63) <= v < 2**63:
            raise InvalidInputError(f"integer {v} does not fit in 64 bits (signed)")
        out.append(_INT)
        out += struct.pack("<q", v)
    elif isinstance(v, float):
        out.append(_FLOAT)
        out += struct.pack("<d", v)
    elif isinstance(v, str):
        raw = v.encode("utf-8")
        out.append(_STR)
        _len(out, len(raw))
        out += raw
    elif isinstance(v, (bytes, bytearray, memoryview)):
        raw = bytes(v)
        out.append(_BYTES)
        _len(out, len(raw))
        out += raw
    elif isinstance(v, (list, tuple)):
        out.append(_LIST)
        _len(out, len(v))
        for item in v:
            _encode(item, out, depth + 1)
    elif isinstance(v, dict):
        items = []
        for k, item in v.items():
            if not isinstance(k, str):
                raise InvalidInputError(f"dict keys must be strings, not {type(k).__name__}")
            items.append((k.encode("utf-8"), item))
        items.sort(key=lambda kv: kv[0])
        out.append(_MAP)
        _len(out, len(items))
        for raw, item in items:
            _len(out, len(raw))
            out += raw
            _encode(item, out, depth + 1)
    else:
        raise InvalidInputError(f"cannot store a {type(v).__name__}")


def decode_value(data: bytes) -> Any:
    """The Python value of Driply-encoded bytes."""
    value, pos = _decode(memoryview(data), 0, 0)
    if pos != len(data):
        raise CorruptionError("trailing bytes after value")
    return value


def _decode(b: memoryview, pos: int, depth: int) -> tuple[Any, int]:
    if depth > _MAX_DEPTH:
        raise CorruptionError("value is nested too deeply")

    def take(n: int) -> memoryview:
        nonlocal pos
        if pos + n > len(b):
            raise CorruptionError("value is cut short")
        part = b[pos : pos + n]
        pos += n
        return part

    def length() -> int:
        return int(struct.unpack("<I", take(4))[0])

    tag = take(1)[0]
    if tag == _NULL:
        return None, pos
    if tag == _FALSE:
        return False, pos
    if tag == _TRUE:
        return True, pos
    if tag == _INT:
        return struct.unpack("<q", take(8))[0], pos
    if tag == _FLOAT:
        return struct.unpack("<d", take(8))[0], pos
    if tag == _STR:
        return bytes(take(length())).decode("utf-8"), pos
    if tag == _BYTES:
        return bytes(take(length())), pos
    if tag == _LIST:
        items = []
        for _ in range(length()):
            item, pos = _decode(b, pos, depth + 1)
            items.append(item)
        return items, pos
    if tag == _MAP:
        m: dict[str, Any] = {}
        for _ in range(length()):
            key = bytes(take(length())).decode("utf-8")
            m[key], pos = _decode(b, pos, depth + 1)
        return m, pos
    raise CorruptionError(f"unknown value tag {tag}")


# ---------------------------------------------------------------------------
# Results
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Record:
    id: str
    version: int
    value: Any


@dataclass(frozen=True)
class Hit:
    """One search hit: the record as it is now, and where the match is."""

    collection: str
    id: str
    score: float
    record: Record
    #: Position from 1 among the word matches, or None.
    keyword_rank: int | None
    vector_rank: int | None
    #: (index, start, end) of the best chunk, UTF-8 byte offsets into the text, or None.
    chunk: tuple[int, int, int] | None

    @property
    def passage(self) -> str | None:
        """The best chunk's text, for a document hit."""
        value = self.record.value
        if self.chunk is None or not isinstance(value, dict) or not isinstance(value.get("text"), str):
            return None
        _, start, end = self.chunk
        return value["text"].encode("utf-8")[start:end].decode("utf-8", errors="replace")


@dataclass(frozen=True)
class Leased:
    version: int
    fencing_token: int
    lease_expires_ms: int


@dataclass(frozen=True)
class TaskState:
    id: str
    version: int
    status: str
    fencing_token: int
    owner: str | None
    lease_expires_ms: int
    payload: Any
    intent: Any
    outcome: Any


# ---------------------------------------------------------------------------
# The client
# ---------------------------------------------------------------------------


class _Api:
    """Message classes and method stubs, built at run time from the descriptor set the
    server's build writes (server_api.binpb), so no generated code is needed."""

    def __init__(self, channel: Any) -> None:
        self.channel = channel
        from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

        raw = resources.files("driply").joinpath("server_api.binpb").read_bytes()
        files = descriptor_pb2.FileDescriptorSet.FromString(raw)
        pool = descriptor_pool.DescriptorPool()
        for f in files.file:
            pool.Add(f)
        self.m = {}
        for name in pool.FindFileByName("driply.proto").message_types_by_name:
            self.m[name] = message_factory.GetMessageClass(pool.FindMessageTypeByName(f"driply.v1.{name}"))
        service = pool.FindServiceByName("driply.v1.Driply")
        self.calls = {}
        for method in service.methods:
            out = self.m[method.output_type.name]
            self.calls[method.name] = channel.unary_unary(
                f"/driply.v1.Driply/{method.name}",
                request_serializer=lambda msg: msg.SerializeToString(),
                response_deserializer=out.FromString,
            )


class Server:
    """A connection to driply-server's public listener.

    ``address`` is ``host:port``. ``token`` is an API token (``drp_<id>_<secret>``).
    ``ca_file`` is the certificate authority (PEM) that signed the server's certificate;
    without it the system's roots are used. ``server_name`` is the name in that
    certificate, when it differs from the host in ``address``.

    ``nodes`` (node ID to ``host:port``) are the group's other public listeners. With
    them the client follows the leader: a node that answers "not the leader" names the
    one that is, and a node that cannot be reached is skipped for the next. A write
    retried on another node keeps its command ID, so the server applies it once.
    ``connect_timeout`` is how long, with ``nodes``, the client waits for a node it is not
    connected to before trying the next (a stopped node can take seconds to refuse).
    """

    def __init__(
        self,
        address: str,
        token: str,
        *,
        ca_file: str | None = None,
        server_name: str | None = None,
        timeout: float = 10.0,
        retries: int = 3,
        nodes: Mapping[int, str] | None = None,
        connect_timeout: float = 0.5,
    ) -> None:
        try:
            import grpc
        except ImportError as e:  # pragma: no cover - depends on the environment
            raise ImportError('driply.server needs grpcio and protobuf: pip install "driply[server]"') from e
        self._grpc = grpc
        roots = Path(ca_file).read_bytes() if ca_file else None
        self._credentials = grpc.ssl_channel_credentials(roots)
        self._options = [("grpc.ssl_target_name_override", server_name)] if server_name else []
        self._addresses = [address] + [a for a in (nodes or {}).values() if a != address]
        self._node_address = {int(k): v for k, v in (nodes or {}).items()}
        self._apis: dict[str, _Api] = {}
        self._states: dict[str, Any] = {}
        self._watchers: dict[str, Any] = {}
        self._current = address
        self._api = self._connect(address)
        self._metadata = (("authorization", f"Bearer {token}"),)
        self._timeout = timeout
        self._retries = retries
        self._connect_timeout = connect_timeout

    @property
    def address(self) -> str:
        """The node this client sends to now."""
        return self._current

    def close(self) -> None:
        for address, api in self._apis.items():
            if address in self._watchers:
                api.channel.unsubscribe(self._watchers.pop(address))
            api.channel.close()
        self._apis.clear()

    def _connect(self, address: str) -> _Api:
        if address not in self._apis:
            channel = self._grpc.secure_channel(address, self._credentials, options=self._options)
            self._apis[address] = _Api(channel)
            # Kept current by gRPC, so a call on a connected channel is not slowed down.
            def watch(state: Any, a: str = address) -> None:
                self._states[a] = state

            channel.subscribe(watch)
            self._watchers[address] = watch
        return self._apis[address]

    def _switch(self, address: str) -> None:
        self._current = address
        self._api = self._connect(address)

    def __enter__(self) -> Server:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # --- plumbing ---------------------------------------------------------

    def _call(self, method: str, request: Any) -> Any:
        """One call, retried (same request, so the same command ID) while unavailable,
        and sent on to the leader when this node is not it (with ``nodes``)."""
        attempt = 0
        hops = 0
        while True:
            try:
                if len(self._addresses) > 1 and not self._reachable():
                    raise UnavailableError(f"unavailable: {self._current} did not connect")
                return self._api.calls[method](request, timeout=self._timeout, metadata=self._metadata)
            except (self._grpc.RpcError, UnavailableError) as e:
                error = e if isinstance(e, UnavailableError) else self._error(e)
                known = error.leader in self._node_address if isinstance(error, NotLeaderError) else False
                if isinstance(error, NotLeaderError) and known and hops < 2 * len(self._addresses):
                    hops += 1
                    self._switch(self._node_address[error.leader])  # type: ignore[index]
                    continue
                many = len(self._addresses) > 1
                retry = isinstance(error, UnavailableError) or (isinstance(error, NotLeaderError) and many)
                attempt += 1
                if not retry or attempt > self._retries * len(self._addresses):
                    raise error from None
                if len(self._addresses) > 1:
                    # Another node may lead now, or be the one still up.
                    i = self._addresses.index(self._current) if self._current in self._addresses else -1
                    self._switch(self._addresses[(i + 1) % len(self._addresses)])
                time.sleep(min(0.1 * attempt, 1.0))

    def _reachable(self) -> bool:
        """Whether the current node's channel is connected, or connects within
        ``connect_timeout``."""
        if self._states.get(self._current) == self._grpc.ChannelConnectivity.READY:
            return True
        future = self._grpc.channel_ready_future(self._api.channel)
        try:
            future.result(timeout=self._connect_timeout)
            return True
        except self._grpc.FutureTimeoutError:
            future.cancel()
            return False

    def _error(self, e: Any) -> DriplyError:
        message = e.details() or str(e.code())
        code = message.split(":", 1)[0]
        for key, value in e.trailing_metadata() or ():
            if key == "driply-code":
                code = value
        if code == "not_leader":
            leader = next((v for k, v in e.trailing_metadata() or () if k == "driply-leader"), None)
            return NotLeaderError(message, int(leader) if leader and leader.isdigit() else None)
        if code in _ERRORS:
            return _ERRORS[code](message)
        grpc = self._grpc
        if e.code() in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
            return UnavailableError(message)
        if e.code() in (grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.PERMISSION_DENIED):
            return UnauthorizedError(message)
        if e.code() == grpc.StatusCode.UNIMPLEMENTED:
            return InternalError(f"unimplemented: this server does not have that call ({message})")
        return InternalError(message)

    def _op(self, op_name: str, **fields: Any) -> Any:
        m = self._api.m
        names = {
            "put": "Put",
            "put_if": "PutIf",
            "delete": "Delete",
            "append": "Append",
            "checkpoint": "CheckpointPut",
            "task_create": "TaskCreate",
            "task_lease": "TaskLease",
            "task_finish": "TaskFinish",
            "task_reconcile": "TaskReconcile",
            "remember": "Remember",
            "forget": "Forget",
        }
        return m["Op"](**{op_name: m[names[op_name]](**fields)})

    def execute(self, ops: Sequence[Any]) -> list[Any]:
        """Run operations (from the ``op_*`` helpers) as one command: all or nothing."""
        request = self._api.m["ExecuteRequest"](
            command_id=uuid.uuid4().hex, first_attempt_ms=int(time.time() * 1000), ops=list(ops)
        )
        out = []
        for r in self._call("Execute", request).results:
            which = r.WhichOneof("result")
            if which == "task":
                out.append(Leased(r.task.version, r.task.fencing_token, r.task.lease_expires_ms))
            elif which == "appended":
                out.append((r.appended.seq, r.appended.duplicate))
            else:
                out.append(getattr(r, which) if which else None)
        return out

    def _one(self, op: Any) -> Any:
        return self.execute([op])[0]

    # --- operations, for execute() -----------------------------------------

    def op_put(self, collection: str, id: str, value: Any) -> Any:
        return self._op("put", collection=collection, id=id, value=encode_value(value))

    def op_put_if(self, collection: str, id: str, expected_version: int, value: Any) -> Any:
        return self._op(
            "put_if", collection=collection, id=id, expected_version=expected_version, value=encode_value(value)
        )

    def op_delete(self, collection: str, id: str) -> Any:
        return self._op("delete", collection=collection, id=id)

    def op_put_document(
        self,
        collection: str,
        id: str,
        text: str,
        *,
        acl: Iterable[str] = (),
        chunks: Iterable[tuple[int, int, Sequence[float]]] = (),
        model: str | None = None,
        metadata: Any = None,
        uri: str | None = None,
        language: str | None = None,
    ) -> Any:
        """A search document: ``text``, who may find it (``acl``; ``"*"`` is everyone),
        and its chunks as ``(start, end, vector)`` with UTF-8 byte offsets into ``text``,
        embedded by ``model``. The same shape driply-search's ``put_document`` stores."""
        chunk_values = []
        dims = 0
        for start, end, vector in chunks:
            if any(not math.isfinite(x) for x in vector):
                raise InvalidInputError("chunk vectors must be finite numbers")
            dims = len(vector)
            chunk_values.append([int(start), int(end), struct.pack(f"<{len(vector)}f", *vector)])
        if chunk_values and not model:
            raise InvalidInputError("a document with embedded chunks names its model")
        value = {
            "rev": 0,  # the index recomputes it from the content
            "uri": uri,
            "hash": None,
            "lang": language,
            "acl": list(acl),
            "text": text,
            "text_ref": None,
            "fetched_at": None,
            "model": model,
            "dims": dims,
            "chunks": chunk_values,
            "meta": metadata,
        }
        return self.op_put(collection, id, value)

    def op_append(self, stream: str, event_id: str, payload: Any) -> Any:
        return self._op("append", stream=stream, event_id=event_id, payload=encode_value(payload))

    def op_checkpoint(self, agent: str, expected_version: int, payload: Any) -> Any:
        return self._op("checkpoint", agent=agent, expected_version=expected_version, payload=encode_value(payload))

    def op_create_task(self, id: str, payload: Any = None) -> Any:
        return self._op("task_create", id=id, payload=encode_value(payload))

    def op_lease_task(self, id: str, worker: str, ttl_ms: int, intent: Any = None) -> Any:
        return self._op("task_lease", id=id, worker=worker, ttl_ms=ttl_ms, intent=encode_value(intent))

    def op_finish_task(self, id: str, worker: str, fencing_token: int, status: str, outcome: Any = None) -> Any:
        return self._op(
            "task_finish",
            id=id,
            worker=worker,
            fencing_token=fencing_token,
            status=status,
            outcome=encode_value(outcome),
        )

    def op_reconcile_task(self, id: str, status: str, outcome: Any = None) -> Any:
        return self._op("task_reconcile", id=id, status=status, outcome=encode_value(outcome))

    def op_remember(
        self,
        memory_id: str,
        owner: str,
        scope: str,
        content: str,
        *,
        model: str,
        embedding: Sequence[float],
        kind: str = "semantic",
        source_refs: Iterable[str] = (),
        confidence: float = 0.5,
        expires_at_ms: int = 0,
    ) -> Any:
        return self._op(
            "remember",
            memory_id=memory_id,
            owner=owner,
            scope=scope,
            kind=kind,
            content=content,
            model=model,
            embedding=list(embedding),
            source_refs=list(source_refs),
            confidence=confidence,
            expires_at_ms=expires_at_ms,
        )

    def op_forget(self, memory_id: str) -> Any:
        return self._op("forget", memory_id=memory_id)

    # --- one operation each -------------------------------------------------

    def put(self, collection: str, id: str, value: Any) -> int:
        """Store a record; returns its new version."""
        return int(self._one(self.op_put(collection, id, value)))

    def put_if(self, collection: str, id: str, expected_version: int, value: Any) -> int:
        """Store a record if it is still at ``expected_version`` (0: absent), else ConflictError."""
        return int(self._one(self.op_put_if(collection, id, expected_version, value)))

    def delete(self, collection: str, id: str) -> bool:
        return bool(self._one(self.op_delete(collection, id)))

    def put_document(self, collection: str, id: str, text: str, **kwargs: Any) -> int:
        """See :meth:`op_put_document`. Returns the record's version."""
        return int(self._one(self.op_put_document(collection, id, text, **kwargs)))

    def append(self, stream: str, event_id: str, payload: Any) -> tuple[int, bool]:
        """Append an event; ``(seq, duplicate)``. A repeated ``event_id`` is not added twice."""
        result: tuple[int, bool] = self._one(self.op_append(stream, event_id, payload))
        return result

    def checkpoint(self, agent: str, expected_version: int, payload: Any) -> int:
        return int(self._one(self.op_checkpoint(agent, expected_version, payload)))

    def create_task(self, id: str, payload: Any = None) -> Leased:
        result: Leased = self._one(self.op_create_task(id, payload))
        return result

    def lease_task(self, id: str, worker: str, ttl_ms: int, intent: Any = None) -> Leased:
        """Lease a pending (or expired) task to ``worker``; keep the fencing token."""
        result: Leased = self._one(self.op_lease_task(id, worker, ttl_ms, intent))
        return result

    def finish_task(self, id: str, worker: str, fencing_token: int, status: str, outcome: Any = None) -> Leased:
        """``status``: completed, failed or uncertain. ConflictError when the lease moved on."""
        result: Leased = self._one(self.op_finish_task(id, worker, fencing_token, status, outcome))
        return result

    def reconcile_task(self, id: str, status: str, outcome: Any = None) -> Leased:
        result: Leased = self._one(self.op_reconcile_task(id, status, outcome))
        return result

    def remember(self, memory_id: str, owner: str, scope: str, content: str, **kwargs: Any) -> int:
        """Store an agent memory with its embedding; see :meth:`op_remember`."""
        return int(self._one(self.op_remember(memory_id, owner, scope, content, **kwargs)))

    def forget(self, memory_id: str) -> bool:
        return bool(self._one(self.op_forget(memory_id)))

    # --- reads --------------------------------------------------------------

    def get(self, collection: str, id: str) -> Record | None:
        r = self._call("Get", self._api.m["GetRequest"](collection=collection, id=id))
        return _record(r.record) if r.found else None

    def scan(self, collection: str, after: str = "", limit: int = 100) -> tuple[list[Record], bool]:
        """Records after ``after`` in ID order; ``(records, more)``."""
        r = self._call("Scan", self._api.m["ScanRequest"](collection=collection, after=after, limit=limit))
        return [_record(x) for x in r.records], bool(r.more)

    def get_checkpoint(self, agent: str) -> Record | None:
        c = self._call("CheckpointGet", self._api.m["CheckpointGetRequest"](agent=agent))
        return Record(agent, c.version, decode_value(c.payload)) if c.found else None

    def task(self, id: str) -> TaskState | None:
        t = self._call("TaskGet", self._api.m["TaskGetRequest"](id=id))
        if not t.found:
            return None
        return TaskState(
            id=t.id,
            version=t.version,
            status=t.status,
            fencing_token=t.fencing_token,
            owner=t.owner or None,
            lease_expires_ms=t.lease_expires_ms,
            payload=decode_value(t.payload),
            intent=decode_value(t.intent),
            outcome=decode_value(t.outcome),
        )

    def search(
        self,
        collections: Sequence[str],
        *,
        text: str = "",
        vector: Sequence[float] | None = None,
        model: str = "",
        limit: int = 10,
        principals: Iterable[str] = (),
        offset: int = 0,
    ) -> list[Hit]:
        """Documents by words, by a query vector (from ``model``), or both fused.
        ``principals``: the end user's; empty means no ACL filter. At most 100 hits a
        call; ``offset`` skips hits, for the next page (see ``search_all``)."""
        return self._search_page(collections, text, vector, model, limit, principals, offset)[0]

    def search_all(
        self,
        collections: Sequence[str],
        *,
        text: str = "",
        vector: Sequence[float] | None = None,
        model: str = "",
        principals: Iterable[str] = (),
        page: int = 100,
    ) -> Iterator[Hit]:
        """Every hit, best first, a page at a time: at most 1000 (the server's depth).
        Pages agree only while nothing is written between them."""
        principals = list(principals)
        offset = 0
        while True:
            hits, more = self._search_page(collections, text, vector, model, page, principals, offset)
            yield from hits
            if not more or not hits:
                return
            offset += len(hits)

    def _search_page(
        self,
        collections: Sequence[str],
        text: str,
        vector: Sequence[float] | None,
        model: str,
        limit: int,
        principals: Iterable[str],
        offset: int,
    ) -> tuple[list[Hit], bool]:
        request = self._api.m["SearchRequest"](
            collections=list(collections),
            text=text,
            vector=list(vector or ()),
            model=model,
            limit=limit,
            principals=list(principals),
            offset=offset,
        )
        response = self._call("Search", request)
        return [_hit(h) for h in response.hits], response.more

    def prepare_search(
        self,
        collections: Sequence[str],
        *,
        words: bool = True,
        model: str = "",
        dims: int = 0,
    ) -> bool:
        """Have every node build and keep an index for searches of ``collections`` (by
        words, and by ``dims``-dimensional vectors from ``model`` when given) from now on,
        so the first search does not build it from every record. Call it before loading.
        Writers only. True when the kind was new; a workspace records at most 8."""
        request = self._api.m["PrepareSearchRequest"](
            collections=list(collections), words=words, model=model, dims=dims
        )
        return bool(self._call("PrepareSearch", request).recorded)

    def drop_search(
        self,
        collections: Sequence[str],
        *,
        words: bool = True,
        model: str = "",
        dims: int = 0,
    ) -> bool:
        """Stop keeping the index ``prepare_search`` asked for (exactly that kind). Nodes
        let it go once no search has used it for a minute; a later search records it
        again. Writers only. True when it was recorded."""
        request = self._api.m["PrepareSearchRequest"](
            collections=list(collections), words=words, model=model, dims=dims
        )
        return bool(self._call("DropSearch", request).dropped)

    def recall(
        self,
        scope: str,
        *,
        vector: Sequence[float] | None = None,
        model: str = "",
        text: str = "",
        limit: int = 10,
    ) -> list[Hit]:
        """Memories of ``scope`` nearest the query (expired ones left out)."""
        request = self._api.m["SearchRequest"](
            text=text, vector=list(vector or ()), model=model, limit=limit, principals=[scope], memories=True
        )
        return [_hit(h) for h in self._call("Search", request).hits]

    def info(self) -> dict[str, Any]:
        i = self._call("Info", self._api.m["InfoRequest"]())
        return {"workspace": i.workspace, "node": i.node, "build": i.build, "role": i.role, "agents": list(i.agents)}


def _record(r: Any) -> Record:
    return Record(r.id, r.version, decode_value(r.value))


def _hit(h: Any) -> Hit:
    return Hit(
        collection=h.collection,
        id=h.id,
        score=h.score,
        record=_record(h.record),
        keyword_rank=h.keyword_rank or None,
        vector_rank=h.vector_rank or None,
        chunk=(h.chunk_index, h.chunk_start, h.chunk_end) if h.has_chunk else None,
    )
