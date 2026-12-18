"""Search indexes, search documents, embedded memories, fused recall and context
(C ABI minor version 2; ``docs/adr/0008-search.md``).

The caller supplies every embedding: there is no model inside DriplyDB.
"""

from __future__ import annotations

import json
import math
from ctypes import byref, c_uint64
from dataclasses import dataclass
from types import TracebackType
from typing import Any, Dict, List, Mapping, Optional, Sequence, Type, Union

from . import _native as native
from ._values import decode, encode
from .errors import InvalidInputError

#: A list of finite numbers (any sequence of floats, such as a list or an array).
Vector = Sequence[float]


@dataclass(frozen=True)
class Lag:
    """How far a search index is behind its database's change feed."""

    #: Committed changes (of any collection) the index has not applied yet.
    events_behind: int
    #: True while (part of) the index must be refilled from the database.
    rebuilding: bool
    caught_up: bool


def lag(data: Optional[Mapping[str, Any]]) -> Optional[Lag]:
    return None if data is None else Lag(**data)


@dataclass(frozen=True)
class SyncReport:
    events: int
    upserts: int
    deletes: int
    skipped: int
    rebuilt_parts: int
    lag: Lag


@dataclass(frozen=True)
class PartStatus:
    engine: str
    #: Change feed commit the part answers from, or "rebuilding".
    searchable: Union[int, str]
    #: Change feed commit saved to disk, or "rebuilding".
    durable: Union[int, str]
    docs: int
    entries: int
    disk_bytes: int


@dataclass(frozen=True)
class SearchStatus:
    name: str
    #: The change feed's head commit.
    head: int
    #: "memory", "plain" or "sealed" (an encrypted database).
    storage: str
    lag: Lag
    keyword: Optional[PartStatus]
    vector: Optional[PartStatus]


@dataclass(frozen=True)
class SearchHit:
    collection: str
    id: str
    score: float
    keyword_rank: Optional[int]
    vector_rank: Optional[int]
    #: ``{"index", "start", "end"}`` of the best matching chunk, or None.
    chunk: Optional[Dict[str, int]]
    #: The current document, read from the database (chunk vectors left out).
    document: Dict[str, Any]


@dataclass(frozen=True)
class SearchResult:
    hits: List[SearchHit]
    lag: Lag
    #: Candidates found and dropped by the database recheck.
    diagnostics: Dict[str, int]


@dataclass(frozen=True)
class ContextItem:
    memory_id: str
    content: str
    truncated: bool
    estimated_tokens: int
    score: float
    kind: str
    source_refs: List[str]
    confidence: float
    verification_status: str
    observed_at: int


@dataclass(frozen=True)
class Context:
    items: List[ContextItem]
    budget_tokens: int
    estimated_tokens_used: int
    #: Token counts are estimates (about four characters per token), not a tokenizer's.
    tokens_are_estimates: bool
    omitted_for_budget: int
    duplicates_removed: int
    scan_truncated: bool
    index_lag: Optional[Lag] = None


def as_vector(what: str, value: Any) -> List[float]:
    """A list of finite floats, checked before it is sent."""
    if isinstance(value, (str, bytes)) or not hasattr(value, "__iter__"):
        raise InvalidInputError(f"{what} must be a sequence of finite numbers")
    out = []
    for x in value:
        if isinstance(x, bool) or not isinstance(x, (int, float)) and not hasattr(x, "__float__"):
            raise InvalidInputError(f"{what} must be a sequence of finite numbers")
        f = float(x)
        if not math.isfinite(f):
            raise InvalidInputError(f"{what} must be a sequence of finite numbers")
        out.append(f)
    return out


def request_json(what: str, fields: Mapping[str, Any]) -> native.Str:
    """The fields that are not None, as JSON."""
    try:
        text = json.dumps({k: v for k, v in fields.items() if v is not None}, ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError) as e:
        raise InvalidInputError(f"{what} cannot be written as JSON: {e}") from e
    return native.text(text)


def document_json(document: Mapping[str, Any]) -> native.Str:
    if not isinstance(document, Mapping):
        raise InvalidInputError("document must be a mapping")
    doc = dict(document)
    chunks = doc.get("chunks")
    if chunks is not None:
        if isinstance(chunks, (str, bytes)) or not hasattr(chunks, "__iter__"):
            raise InvalidInputError("document: chunks must be a list")
        doc["chunks"] = [
            {**c, "vector": as_vector("chunk vector", c.get("vector", ()))} if isinstance(c, Mapping) else c for c in chunks
        ]
    return native.text(encode(doc))


def recall_value(out: Mapping[str, Any]) -> Dict[str, Any]:
    """The extra fields of a fused recall result."""
    return {"ranks": out.get("ranks", []), "index_lag": lag(out.get("index_lag"))}


def context_value(out: Mapping[str, Any]) -> Context:
    items = [ContextItem(**i) for i in out.pop("items")]
    index_lag = lag(out.pop("index_lag", None))
    return Context(items=items, index_lag=index_lag, **out)


class SearchIndex:
    """A keyword and/or vector index over search documents, or (opened with
    ``memory=``) over embedded memories. It follows its database's change feed:
    call :meth:`sync` to bring it up to date. Every hit is checked against the
    database before it is returned, so deleted, changed or forbidden documents are
    dropped. Open one with :meth:`Database.open_search`; close it when done."""

    def __init__(self, handle: int, database: Any) -> None:
        self._handle = handle
        self._database = database
        self._closed = False

    @property
    def closed(self) -> bool:
        return self._closed

    def sync(self) -> SyncReport:
        """Apply every committed change the index has not seen (refilling it when
        it cannot continue: new, damaged, behind a trimmed feed, or restored)."""
        return _report(native.call_json("driply_search_sync", self._handle))

    def rebuild(self) -> SyncReport:
        """Throw the index contents away and refill them from the database."""
        return _report(native.call_json("driply_search_rebuild", self._handle))

    def flush(self) -> None:
        """Save the index to its ``dir`` now (a sync saves only every so many
        changes or seconds) and tell the change feed how far it got."""
        native.call("driply_search_flush", self._handle)

    def status(self) -> SearchStatus:
        out = decode(native.call_json("driply_search_status", self._handle) or b"{}")
        part = lambda p: None if p is None else PartStatus(**p)  # noqa: E731
        return SearchStatus(
            name=out["name"],
            head=out["head"],
            storage=out["storage"],
            lag=Lag(**out["lag"]),
            keyword=part(out["keyword"]),
            vector=part(out["vector"]),
        )

    def search(
        self,
        text: Optional[str] = None,
        *,
        vector: Optional[Vector] = None,
        limit: int = 10,
        collections: Optional[Sequence[str]] = None,
        principals: Optional[Sequence[str]] = None,
        allowed_collections: Optional[Sequence[str]] = None,
        strict: Optional[bool] = None,
        oversample: Optional[int] = None,
        within: Any = None,
    ) -> SearchResult:
        """Search by words (``text``), by meaning (``vector``, from the documents'
        model) or both, fused by rank. ``principals`` limits the hits to documents
        whose ACL names one of them or "*"; it is the caller's own statement of who
        is asking, not a security boundary inside one process. ``within`` is a
        :class:`Transaction` of the same database to search its view (uncommitted
        writes are rechecked there; the index itself holds committed data)."""
        access = None
        if principals is not None or allowed_collections is not None:
            access = {
                "principals": None if principals is None else list(principals),
                "collections": None if allowed_collections is None else list(allowed_collections),
            }
            access = {k: v for k, v in access.items() if v is not None}
        request = request_json(
            "search request",
            {
                "text": text,
                "vector": None if vector is None else as_vector("vector", vector),
                "limit": limit,
                "collections": None if collections is None else list(collections),
                "strict": strict,
                "oversample": oversample,
                "access": access,
            },
        )
        target = 0 if within is None else within._handle
        out = decode(native.call_json("driply_search", self._handle, target, request) or b"{}")
        hits = [SearchHit(**h) for h in out["hits"]]
        return SearchResult(hits=hits, lag=Lag(**out["lag"]), diagnostics=out["diagnostics"])

    def close(self) -> None:
        """Close the handle; nothing is saved. Closing twice is fine. Call
        :meth:`flush` first if the index should not replay changes at the next open."""
        if not self._closed:
            native.call("driply_search_close", self._handle)
            self._closed = True

    def __enter__(self) -> "SearchIndex":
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


def _report(data: Optional[bytes]) -> SyncReport:
    out = decode(data or b"{}")
    out["lag"] = Lag(**out["lag"])
    return SyncReport(**out)


def open_search(db_handle: int, database: Any, config: Mapping[str, Any]) -> SearchIndex:
    handle = c_uint64(0)
    native.call("driply_search_open", db_handle, request_json("search config", config), byref(handle))
    return SearchIndex(handle.value, database)


__all__ = [
    "Context",
    "ContextItem",
    "Lag",
    "PartStatus",
    "SearchHit",
    "SearchIndex",
    "SearchResult",
    "SearchStatus",
    "SyncReport",
]
