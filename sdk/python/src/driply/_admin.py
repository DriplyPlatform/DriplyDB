"""Result types and helpers for secondary indexes and data import (C ABI minor version 1).

The methods that use them live on :class:`driply.Database` and
:class:`driply.Transaction`; this module only holds what they return.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Mapping, Optional, Union

from .errors import InvalidInputError

PathLike = Union[str, "os.PathLike[str]"]


@dataclass(frozen=True)
class IndexInfo:
    """A secondary index. ``state`` is "building" (writes maintain it, queries do
    not use it yet), "ready" or "dropping"."""

    collection: str
    name: str
    field: str
    state: str


@dataclass(frozen=True)
class IndexCheck:
    """The result of checking one index against its records."""

    collection: str
    name: str
    state: str
    #: True when ``missing`` and ``stale`` are both 0.
    consistent: bool
    #: Records looked at (for an index still building: those already covered).
    records: int
    entries: int
    #: Records with no entry, or none for their current value.
    missing: int
    #: Entries whose record is gone or now has another value.
    stale: int
    #: Up to ten of the problems, in words.
    examples: List[str]


@dataclass(frozen=True)
class IndexReport:
    """What :meth:`Database.verify_indexes` found."""

    #: True when every index checked is consistent.
    ok: bool
    indexes: List[IndexCheck]


@dataclass(frozen=True)
class ImportProgress:
    """Counts so far, sent to an import's ``progress`` callback after every committed batch."""

    rows_read: int
    inserted: int
    overwritten: int
    skipped: int
    rejected: int
    batches: int


@dataclass(frozen=True)
class RejectedRow:
    """A source row that could not be imported. ``row`` counts from 1."""

    row: int
    byte_offset: int
    reason: str


@dataclass(frozen=True)
class ImportReport:
    """What an import (or a dry run) did.

    ``status`` is "complete", "already_complete" (this job had finished before),
    "failed" (attached to the exception when an import stops) or "dry_run".
    ``raw`` holds the whole report as the library sent it, including keys this
    version of the package does not know.
    """

    status: str
    job: str
    source: str
    format: str
    collection: str
    conflict: str
    rows_read: int
    inserted: int
    overwritten: int
    skipped: int
    rejected: int
    rejects: List[RejectedRow]
    batches: int
    elapsed_ms: int
    rows_per_second: int
    #: Set when this run continued an earlier, interrupted one: the last source row it had committed.
    resumed_after_row: Optional[int] = None
    rejects_file: Optional[str] = None
    table: Optional[str] = None
    #: CSV and SQLite: each column's name, type, and whether the type was "given" or "inferred".
    columns: List[Dict[str, str]] = field(default_factory=list)
    #: The second read of source and target after the last batch; ``verification["ok"]`` is the verdict.
    verification: Optional[Dict[str, Any]] = None
    #: Dry run only: IDs that already exist in the collection.
    conflicts: Optional[int] = None
    #: Dry run only: estimated bytes the import would add.
    estimated_bytes: Optional[int] = None
    #: Dry run only: why the real import would stop; empty if it would not.
    would_fail: List[str] = field(default_factory=list)
    raw: Dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @property
    def verified(self) -> bool:
        """True when the import was verified and source and target agreed."""
        return bool(self.verification and self.verification.get("ok"))

    @classmethod
    def from_json(cls, data: bytes) -> "ImportReport":
        r = json.loads(data)
        return cls(
            status=r["status"],
            job=r["job"],
            source=r["source"],
            format=r["format"],
            collection=r["collection"],
            conflict=r["conflict"],
            rows_read=r["rows_read"],
            inserted=r["inserted"],
            overwritten=r["overwritten"],
            skipped=r["skipped"],
            rejected=r["rejected"],
            rejects=[RejectedRow(x["row"], x["byte_offset"], x["reason"]) for x in r.get("rejects", [])],
            batches=r["batches"],
            elapsed_ms=r["elapsed_ms"],
            rows_per_second=r["rows_per_second"],
            resumed_after_row=r.get("resumed_after_row"),
            rejects_file=r.get("rejects_file"),
            table=r.get("table"),
            columns=list(r.get("columns", [])),
            verification=r.get("verification"),
            conflicts=r.get("conflicts"),
            estimated_bytes=r.get("estimated_bytes"),
            would_fail=list(r.get("would_fail", [])),
            raw=r,
        )


def index_infos(data: Optional[bytes]) -> List[IndexInfo]:
    out = json.loads(data or b"{}")
    return [IndexInfo(i["collection"], i["name"], i["field"], i["state"]) for i in out.get("indexes", [])]


def index_report(data: Optional[bytes]) -> IndexReport:
    out = json.loads(data or b"{}")
    checks = [
        IndexCheck(
            c["collection"],
            c["name"],
            c["state"],
            c["consistent"],
            c["records"],
            c["entries"],
            c["missing"],
            c["stale"],
            list(c["examples"]),
        )
        for c in out.get("indexes", [])
    ]
    return IndexReport(bool(out.get("ok")), checks)


def progress_from_json(data: bytes) -> ImportProgress:
    p = json.loads(data)
    return ImportProgress(p["rows_read"], p["inserted"], p["overwritten"], p["skipped"], p["rejected"], p["batches"])


#: The keyword arguments :meth:`Database.import_file` passes on unchanged.
_PLAIN_OPTIONS = ("format", "id", "conflict", "job", "max_errors", "batch_rows", "batch_bytes", "max_record_bytes",
                  "verify", "restart", "table")


def import_options(source: PathLike, collection: str, options: Mapping[str, Any]) -> str:
    """Build the ``options_json`` of ``driply_import`` from keyword arguments."""
    if not isinstance(collection, str):
        raise InvalidInputError(f"collection must be a string, got {type(collection).__name__}")
    out: Dict[str, Any] = {"source": os.fspath(source), "collection": collection}
    for key in _PLAIN_OPTIONS:
        if options.get(key) is not None:
            out[key] = options[key]
    if options.get("rejects_file") is not None:
        out["rejects_file"] = os.fspath(options["rejects_file"])
    csv = {k: options[k] for k in ("delimiter", "header", "infer_rows", "null_token") if options.get(k) is not None}
    if csv:
        out["csv"] = csv
    if options.get("types") is not None:
        out["types"] = dict(options["types"])
    unknown = set(options) - set(_PLAIN_OPTIONS) - {"rejects_file", "delimiter", "header", "infer_rows", "null_token", "types"}
    if unknown:
        raise InvalidInputError(f"unknown import option(s): {', '.join(sorted(unknown))}")
    try:
        return json.dumps(out, ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError) as e:
        raise InvalidInputError(f"import options cannot be written as JSON: {e}") from e


ProgressCallback = Callable[[ImportProgress], None]
