"""Loads the DriplyDB shared library and declares its functions for ctypes.

This mirrors ``crates/driply-ffi/include/driply.h``. Nothing outside this module
touches ctypes.
"""

from __future__ import annotations

import ctypes
import json
import os
import subprocess
import sys
import threading
from ctypes import CFUNCTYPE, POINTER, Structure, byref, c_char_p, c_int32, c_size_t, c_uint32, c_uint64, c_void_p
from pathlib import Path
from typing import Any, Callable, Optional, Tuple

from .errors import BY_STATUS, DriplyError, LibraryNotFoundError

#: The C ABI version this SDK was written against (the major number: must match).
ABI_VERSION = 1
#: The lowest minor ABI version this SDK works with. Minor version 1 added
#: secondary indexes, explain and import; 2 added search indexes, search
#: documents, embedded memories and fused recall.
ABI_MINOR = 2

KEY_NONE, KEY_RAW, KEY_PASSPHRASE = 0, 1, 2


class Str(Structure):
    """``driply_str``: bytes lent to the library for one call."""

    _fields_ = [("ptr", c_char_p), ("len", c_size_t)]


class Buf(Structure):
    """``driply_buf``: bytes the library hands back; must be freed with ``driply_buf_free``."""

    _fields_ = [("ptr", c_void_p), ("len", c_size_t)]


ABSENT = Str(None, 0)


def text(value: Optional[str]) -> Str:
    """A Python string as a ``driply_str`` (``None`` means "not given")."""
    if value is None:
        return ABSENT
    return raw(value.encode("utf-8"))


def raw(data: bytes) -> Str:
    # Assigning `data` to a c_char_p field makes the structure keep a reference,
    # so the bytes stay alive for as long as the structure does.
    return Str(data, len(data))


def _library_file_name() -> str:
    if sys.platform == "win32":
        return "driply_ffi.dll"
    if sys.platform == "darwin":
        return "libdriply_ffi.dylib"
    return "libdriply_ffi.so"


def _target_dirs(repo: Path) -> list[Path]:
    """Where a source checkout's builds may be: cargo's build folder (moved by
    CARGO_TARGET_DIR or a ``build.target-dir`` setting) and ``target/``."""
    dirs = []
    try:
        out = subprocess.run(
            ["cargo", "metadata", "--format-version", "1", "--no-deps"],
            check=True, capture_output=True, cwd=repo, timeout=60,
        ).stdout
        dirs.append(Path(json.loads(out)["target_directory"]))
    except (OSError, subprocess.SubprocessError, ValueError, KeyError):
        pass
    if repo / "target" not in dirs:
        dirs.append(repo / "target")
    return dirs


def find_library() -> Path:
    """Where the native library is.

    Order: the ``DRIPLY_LIBRARY`` environment variable (a file path); a copy
    packaged inside this package (``driply/_lib``); and, when running from a source
    checkout, the newest build under cargo's build folder (``target/`` unless
    CARGO_TARGET_DIR or a .cargo/config.toml moves it).
    """
    name = _library_file_name()
    from_env = os.environ.get("DRIPLY_LIBRARY")
    if from_env:
        path = Path(from_env)
        if not path.is_file():
            raise LibraryNotFoundError(f"DRIPLY_LIBRARY points at {from_env!r}, which is not a file")
        return path
    here = Path(__file__).resolve().parent
    packaged = here / "_lib" / name
    if packaged.is_file():
        return packaged
    for parent in here.parents:
        if (parent / "Cargo.toml").is_file() and (parent / "crates" / "driply-ffi").is_dir():
            built = [d / profile / name for d in _target_dirs(parent) for profile in ("ffi", "release", "debug")]
            built = [p for p in built if p.is_file()]
            if built:
                return max(built, key=lambda p: p.stat().st_mtime)
            break
    raise LibraryNotFoundError(
        f"could not find {name}. Build it with `cargo build -p driply-ffi --profile ffi` "
        "and set the DRIPLY_LIBRARY environment variable to the file's path."
    )


_H = c_uint64
_OUT_U64 = POINTER(c_uint64)
_OUT_I32 = POINTER(c_int32)
_OUT_BUF = POINTER(Buf)

#: ``driply_progress_fn``: ``void (*)(void *user_data, const uint8_t *json, size_t len)``.
PROGRESS_FN = CFUNCTYPE(None, c_void_p, c_void_p, c_size_t)
#: A null `driply_progress_fn` (ctypes does not accept None for a function pointer).
NO_PROGRESS = PROGRESS_FN()

# name -> argument types. Every one of these returns a status (int32).
_STATUS_FUNCTIONS: dict[str, list[Any]] = {
    "driply_open": [Str, Str, c_int32, Str, _OUT_U64],
    "driply_close": [_H],
    "driply_info": [_H, _OUT_BUF],
    "driply_backup": [_H, Str, _OUT_U64],
    "driply_backup_with_key": [_H, Str, c_int32, Str, _OUT_U64],
    "driply_txn_begin": [_H, c_uint64, _OUT_U64],
    "driply_txn_commit": [_H],
    "driply_txn_abort": [_H],
    "driply_put": [_H, Str, Str, Str, _OUT_U64],
    "driply_put_if": [_H, Str, Str, c_uint64, Str, _OUT_U64],
    "driply_get": [_H, Str, Str, _OUT_BUF, _OUT_I32],
    "driply_delete": [_H, Str, Str, _OUT_I32],
    "driply_scan": [_H, Str, Str, c_uint32, _OUT_BUF],
    "driply_query": [_H, Str, Str, Str, _OUT_BUF],
    "driply_stream_append": [_H, Str, Str, Str, _OUT_U64, _OUT_I32],
    "driply_stream_read": [_H, Str, Str, c_uint64, c_uint32, _OUT_BUF],
    "driply_stream_ack": [_H, Str, Str, c_uint64, _OUT_U64],
    "driply_memory_put": [_H, Str, _OUT_U64],
    "driply_memory_get": [_H, Str, _OUT_BUF, _OUT_I32],
    "driply_memory_forget": [_H, Str, _OUT_I32],
    "driply_memory_recall": [_H, Str, Str, c_uint32, c_uint64, _OUT_BUF],
    "driply_checkpoint_put": [_H, Str, c_uint64, Str, _OUT_U64],
    "driply_checkpoint_get": [_H, Str, _OUT_BUF, _OUT_I32],
    "driply_task_create": [_H, Str, Str, _OUT_BUF],
    "driply_task_get": [_H, Str, _OUT_BUF, _OUT_I32],
    "driply_task_lease": [_H, Str, Str, c_uint64, c_uint64, Str, _OUT_BUF],
    "driply_task_finish": [_H, Str, c_uint64, Str, Str, _OUT_BUF],
    "driply_task_reconcile": [_H, Str, Str, Str, _OUT_BUF],
    # ABI minor version 1
    "driply_index_create": [_H, Str, Str, Str, Str],
    "driply_index_build": [_H, Str, Str],
    "driply_index_drop": [_H, Str, Str, _OUT_I32],
    "driply_index_list": [_H, Str, _OUT_BUF],
    "driply_index_verify": [_H, Str, _OUT_BUF],
    "driply_explain": [_H, Str, Str, Str, _OUT_BUF],
    "driply_import": [_H, Str, PROGRESS_FN, c_void_p, _OUT_BUF],
    "driply_import_dry_run": [_H, Str, _OUT_BUF],
    # ABI minor version 2
    "driply_search_open": [_H, Str, _OUT_U64],
    "driply_search_close": [_H],
    "driply_search_sync": [_H, _OUT_BUF],
    "driply_search_rebuild": [_H, _OUT_BUF],
    "driply_search_status": [_H, _OUT_BUF],
    "driply_search_flush": [_H],
    "driply_search": [_H, _H, Str, _OUT_BUF],
    "driply_document_put": [_H, Str, Str, _OUT_U64],
    "driply_document_get": [_H, Str, Str, _OUT_BUF, _OUT_I32],
    "driply_document_delete": [_H, Str, Str, _OUT_I32],
    "driply_memory_put_embedded": [_H, Str, Str, _OUT_U64],
    "driply_memory_recall_with": [_H, _H, Str, _OUT_BUF],
    "driply_memory_context": [_H, _H, Str, _OUT_BUF],
}

_lib: Optional[ctypes.CDLL] = None
_lock = threading.Lock()


def lib() -> ctypes.CDLL:
    """The loaded library (loaded and checked on first use)."""
    global _lib
    if _lib is not None:
        return _lib
    with _lock:
        if _lib is not None:
            return _lib
        path = find_library()
        try:
            loaded = ctypes.CDLL(str(path))
        except OSError as e:
            raise LibraryNotFoundError(f"could not load {path}: {e}") from e
        try:
            loaded.driply_abi_version.argtypes = []
            loaded.driply_abi_version.restype = c_uint32
            found = loaded.driply_abi_version()
        except AttributeError as e:
            raise LibraryNotFoundError(f"{path} is not a DriplyDB library") from e
        if found != ABI_VERSION:
            raise LibraryNotFoundError(
                f"{path} implements DriplyDB C ABI version {found}; this SDK needs version {ABI_VERSION}"
            )
        # driply_abi_minor() arrived in minor version 1; a library without it is 0.
        minor = 0
        if hasattr(loaded, "driply_abi_minor"):
            loaded.driply_abi_minor.argtypes = []
            loaded.driply_abi_minor.restype = c_uint32
            minor = loaded.driply_abi_minor()
        if minor < ABI_MINOR:
            raise LibraryNotFoundError(
                f"{path} implements DriplyDB C ABI {found}.{minor}; this SDK needs {ABI_VERSION}.{ABI_MINOR} or newer "
                "(the library is older than this package)"
            )
        for name, argtypes in _STATUS_FUNCTIONS.items():
            function = getattr(loaded, name)
            function.argtypes = argtypes
            function.restype = c_int32
        loaded.driply_version.argtypes = []
        loaded.driply_version.restype = c_char_p
        loaded.driply_last_error_message.argtypes = []
        loaded.driply_last_error_message.restype = c_char_p
        loaded.driply_buf_free.argtypes = [_OUT_BUF]
        loaded.driply_buf_free.restype = None
        _lib = loaded
        return loaded


def _error(library: ctypes.CDLL, status: int) -> DriplyError:
    # The message is kept per thread by the library, so it is ours to read.
    message = (library.driply_last_error_message() or b"").decode("utf-8", "replace")
    return BY_STATUS.get(status, DriplyError)(message or f"DriplyDB error {status}")


def call(name: str, *args: Any) -> None:
    """Call a status-returning function; raise the matching exception on failure."""
    library = lib()
    status = getattr(library, name)(*args)
    if status != 0:
        raise _error(library, status)


def call_json_and_error(name: str, *args: Any) -> Tuple[Optional[bytes], Optional[DriplyError]]:
    """Like :func:`call_json`, for the functions that may return JSON (a report)
    together with an error: both are returned instead of raising."""
    library = lib()
    buf = Buf(None, 0)
    try:
        status = getattr(library, name)(*args, byref(buf))
        data = ctypes.string_at(buf.ptr, buf.len) if buf.ptr else None
        return data, (None if status == 0 else _error(library, status))
    finally:
        library.driply_buf_free(byref(buf))


def progress_callback(receive: Callable[[bytes], None]) -> Any:
    """Wrap ``receive`` as a ``driply_progress_fn``. Keep the result alive for as
    long as the library may call it."""

    def on_progress(_user_data: Any, data: Any, length: int) -> None:
        receive(ctypes.string_at(data, length))

    return PROGRESS_FN(on_progress)


def call_json(name: str, *args: Any, found: bool = False) -> Optional[bytes]:
    """Call a function whose last argument is ``out_json`` (plus ``out_found`` when
    ``found`` is set). Returns the JSON bytes, or ``None`` when nothing was found."""
    buf = Buf(None, 0)
    flag = c_int32(1)
    extra = (byref(buf), byref(flag)) if found else (byref(buf),)
    try:
        call(name, *args, *extra)
        if not flag.value or not buf.ptr:
            return None
        return ctypes.string_at(buf.ptr, buf.len)
    finally:
        lib().driply_buf_free(byref(buf))


def library_version() -> str:
    return (lib().driply_version() or b"").decode("utf-8")


def library_abi() -> Tuple[int, int]:
    """(major, minor) ABI version of the loaded library."""
    loaded = lib()
    return int(loaded.driply_abi_version()), int(loaded.driply_abi_minor())
