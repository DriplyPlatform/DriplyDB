"""DriplyDB for Python.

    import driply

    with driply.open("app.drip") as db:
        db.put("people", "ada", {"name": "Ada", "age": 36})
        print(db.get("people", "ada").value)
        with db.transaction() as tx:          # all of it, or none of it
            tx.put("people", "bob", {"name": "Bob", "age": 25})
            tx.append("audit", "evt-1", {"added": "bob"})
        for row in db.query("from people | filter age > $min", {"min": 30}).rows:
            print(row.id, row.fields)
        db.create_index("people", "by_age", "age")   # queries on age use it
        db.import_file("more_people.jsonl", "people")  # restartable, verified

This package is a thin layer over the DriplyDB C library (``driply_ffi``), loaded
with ctypes. See ``sdk/python/README.md`` for how the library is found.
"""

from ._admin import (
    ImportProgress,
    ImportReport,
    IndexCheck,
    IndexInfo,
    IndexReport,
    RejectedRow,
)
from ._db import (
    Appended,
    Checkpoint,
    Database,
    Event,
    Hit,
    Info,
    Memory,
    QueryResult,
    Recall,
    Record,
    Row,
    Task,
    Transaction,
    open,
)
from ._search import (
    Context,
    ContextItem,
    Lag,
    PartStatus,
    SearchHit,
    SearchIndex,
    SearchResult,
    SearchStatus,
    SyncReport,
)
from ._native import ABI_MINOR, ABI_VERSION, library_abi, library_version
from ._values import Value
from .errors import (
    CancelledError,
    ConflictError,
    CorruptionError,
    DriplyError,
    InternalError,
    InvalidInputError,
    LibraryNotFoundError,
    QuotaExhaustedError,
    StorageIOError,
    UnauthorizedError,
)

try:
    from importlib.metadata import PackageNotFoundError as _NotInstalled
    from importlib.metadata import version as _installed_version

    __version__ = _installed_version("driply")
except _NotInstalled:  # imported straight from a source folder, without installing
    __version__ = "0+unknown"

__all__ = [
    "ABI_MINOR",
    "ABI_VERSION",
    "Appended",
    "CancelledError",
    "Checkpoint",
    "Context",
    "ContextItem",
    "ConflictError",
    "CorruptionError",
    "Database",
    "DriplyError",
    "Event",
    "Hit",
    "ImportProgress",
    "ImportReport",
    "IndexCheck",
    "IndexInfo",
    "IndexReport",
    "Info",
    "Lag",
    "PartStatus",
    "InternalError",
    "InvalidInputError",
    "LibraryNotFoundError",
    "Memory",
    "QueryResult",
    "QuotaExhaustedError",
    "Recall",
    "Record",
    "RejectedRow",
    "Row",
    "SearchHit",
    "SearchIndex",
    "SearchResult",
    "SearchStatus",
    "SyncReport",
    "StorageIOError",
    "Task",
    "Transaction",
    "UnauthorizedError",
    "Value",
    "library_abi",
    "library_version",
    "open",
]
