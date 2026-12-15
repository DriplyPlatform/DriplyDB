"""Exceptions raised by the SDK, one per DriplyDB error code."""

from __future__ import annotations

from typing import Any


class DriplyError(Exception):
    """Base class. ``code`` is the stable name of the error ("conflict", ...)."""

    code: str = "unknown"
    #: Set by ``Database.import_file`` and ``import_dry_run``: the ``ImportReport`` of
    #: what was done before the error (None when nothing was reported).
    report: Any = None

    def __init__(self, message: str, code: str | None = None) -> None:
        super().__init__(message)
        self.message = message
        if code is not None:
            self.code = code


class ConflictError(DriplyError):
    """A version check failed: compare-and-set mismatch, stale fencing token, lease held."""

    code = "conflict"


class InvalidInputError(DriplyError):
    """A bad argument: malformed query or name, closed handle, value that cannot be stored."""

    code = "invalid_input"


class UnauthorizedError(DriplyError):
    """Not permitted: wrong workspace, wrong or missing encryption key, collection not allowed."""

    code = "unauthorized"


class QuotaExhaustedError(DriplyError):
    """A bound was hit: storage quota, scan limit, writer queue."""

    code = "quota_exhausted"


class CorruptionError(DriplyError):
    """Stored bytes could not be decoded: the file is damaged or is not a database."""

    code = "corruption"


class StorageIOError(DriplyError):
    """The operating system or the storage engine failed."""

    code = "io"


class CancelledError(DriplyError):
    """A deadline passed: query timeout, or a transaction left idle too long."""

    code = "cancelled"


class InternalError(DriplyError):
    """A bug inside DriplyDB was caught at the library boundary. Please report it."""

    code = "internal"


class LibraryNotFoundError(DriplyError):
    """The native DriplyDB library could not be found or does not match this SDK."""

    code = "library_not_found"


#: Status number returned by the C ABI -> exception class.
BY_STATUS: dict[int, type[DriplyError]] = {
    1: ConflictError,
    2: InvalidInputError,
    3: UnauthorizedError,
    4: QuotaExhaustedError,
    5: CorruptionError,
    6: StorageIOError,
    7: CancelledError,
    99: InternalError,
}
