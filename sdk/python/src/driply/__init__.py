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

This package is a thin layer over the DriplyDB C library (``driply_ffi``), loaded
with ctypes. See ``sdk/python/README.md`` for how the library is found.
"""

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
from ._native import ABI_VERSION, library_version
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

__version__ = "0.2.0a0"

__all__ = [
    "ABI_VERSION",
    "Appended",
    "CancelledError",
    "Checkpoint",
    "ConflictError",
    "CorruptionError",
    "Database",
    "DriplyError",
    "Event",
    "Hit",
    "Info",
    "InternalError",
    "InvalidInputError",
    "LibraryNotFoundError",
    "Memory",
    "QueryResult",
    "QuotaExhaustedError",
    "Recall",
    "Record",
    "Row",
    "StorageIOError",
    "Task",
    "Transaction",
    "UnauthorizedError",
    "Value",
    "library_version",
    "open",
]
