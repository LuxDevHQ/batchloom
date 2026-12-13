"""ctypes bindings to the Go core (DECISIONS.md D2).

Every export's ``argtypes`` and ``restype`` is declared here and nowhere else.
``tests/test_bindings.py`` checks that :data:`EXPORTS` matches the ``//export``
lines in ``core/`` and that each one resolves in the loaded library.

ctypes releases the GIL for the duration of each foreign call.
"""

from __future__ import annotations

import ctypes
import os
import sys
import threading
from pathlib import Path
from typing import Any, Optional

import msgpack

from batchloom.errors import (
    BatchloomError,
    CoreError,
    CoreLibraryError,
    CorruptStoreError,
    GroupNotFoundError,
    IncompatibleStoreError,
    InvalidArgumentError,
    NotAStoreError,
    PipelineNotFoundError,
    StaleGenerationError,
    StoreClosedError,
    StoreLockedError,
    TopicExistsError,
    TopicNotFoundError,
)

__all__ = ["EXPORTS", "call", "check", "core_version", "library", "library_path"]

# Every store operation shares one C signature (see core/bridge.go):
#   long long Fn(long long handle, void* in, size_t in_len, void** out, size_t* out_len)
_CALL_ARGTYPES: list[type] = [
    ctypes.c_int64,
    ctypes.c_char_p,
    ctypes.c_size_t,
    ctypes.POINTER(ctypes.c_void_p),
    ctypes.POINTER(ctypes.c_size_t),
]

#: Store operations, all with the shared signature above.
CALL_EXPORTS = (
    "StoreOpen",
    "StoreClose",
    "StoreMaintain",
    "TopicCreate",
    "TopicInfo",
    "TopicList",
    "LogAppend",
    "LogPoll",
    "GroupJoin",
    "GroupSync",
    "GroupCommit",
    "GroupLeave",
    "GroupSetOffsets",
    "GroupDescribe",
    "GroupList",
    "SchedulerRegister",
    "SchedulerTick",
    "TaskDone",
    "RunTrigger",
    "RunsList",
    "RunResult",
    "PipelineList",
)

#: Names exported by the core, with (argtypes, restype).
EXPORTS: dict[str, tuple[list[type], Optional[type]]] = {
    "Version": ([], ctypes.c_void_p),
    "LastError": ([ctypes.c_int64], ctypes.c_void_p),
    "FreeBuffer": ([ctypes.c_void_p], None),
    **dict.fromkeys(CALL_EXPORTS, (_CALL_ARGTYPES, ctypes.c_int64)),
}

#: Error kinds sent by the core as a "Kind: message" prefix, and the exception for each.
_ERROR_KINDS: dict[str, type[BatchloomError]] = {
    "InvalidArgument": InvalidArgumentError,
    "TopicNotFound": TopicNotFoundError,
    "TopicExists": TopicExistsError,
    "StoreLocked": StoreLockedError,
    "IncompatibleStore": IncompatibleStoreError,
    "NotAStore": NotAStoreError,
    "StoreClosed": StoreClosedError,
    "CorruptStore": CorruptStoreError,
    "StaleGeneration": StaleGenerationError,
    "GroupNotFound": GroupNotFoundError,
    "PipelineNotFound": PipelineNotFoundError,
}

_ENV_OVERRIDE = "BATCHLOOM_CORE_LIB"
_lock = threading.Lock()
_lib: Optional[ctypes.CDLL] = None


def library_path() -> Path:
    """Where the core library is loaded from.

    ``BATCHLOOM_CORE_LIB`` overrides the default, which is the file next to this module.
    """
    override = os.environ.get(_ENV_OVERRIDE)
    if override:
        return Path(override)
    if sys.platform == "win32":
        name = "_core.dll"
    elif sys.platform == "darwin":
        name = "_core.dylib"
    else:
        name = "_core.so"
    return Path(__file__).with_name(name)


def open_library(path: Path) -> ctypes.CDLL:
    """Load the library at ``path`` and declare every export's signature."""
    if not path.is_file():
        raise CoreLibraryError(
            f"Batchloom core library not found at {path}. "
            "Install a prebuilt wheel, or build from source with Go 1.26+ on PATH."
        )
    try:
        lib = ctypes.CDLL(str(path))
    except OSError as exc:
        message = f"could not load Batchloom core library {path}: {exc}"
        if "initial-exec TLS" in str(exc):
            message += (
                ". This happens on musl-based Linux such as Alpine: Go cannot yet build a "
                "shared library that musl can load at runtime (golang/go#54805). Use a "
                "glibc-based system or image instead, such as python:3.x-slim."
            )
        raise CoreLibraryError(message) from exc
    for name, (argtypes, restype) in EXPORTS.items():
        try:
            fn = getattr(lib, name)
        except AttributeError:
            raise CoreLibraryError(f"core library {path} does not export {name}") from None
        fn.argtypes = argtypes
        fn.restype = restype
    return lib


def library() -> ctypes.CDLL:
    """The loaded core library, loaded on first use."""
    global _lib
    if _lib is None:
        with _lock:
            if _lib is None:
                _lib = open_library(library_path())
    return _lib


def take_string(lib: ctypes.CDLL, ptr: Optional[int]) -> Optional[str]:
    """Copy a C string returned by the core, then free it. ``NULL`` gives ``None``."""
    if not ptr:
        return None
    try:
        return ctypes.string_at(ptr).decode("utf-8")
    finally:
        lib.FreeBuffer(ptr)


def check(rc: int, lib: Optional[ctypes.CDLL] = None) -> int:
    """Return ``rc`` unchanged if it is non-negative, else raise :class:`CoreError`."""
    if rc >= 0:
        return rc
    lib = lib if lib is not None else library()
    message = take_string(lib, lib.LastError(rc))
    raise error_from_message(message or f"core call failed with code {rc} (no message available)")


def error_from_message(message: str) -> BatchloomError:
    """Turn a core error message into the matching exception."""
    kind, sep, rest = message.partition(": ")
    cls = _ERROR_KINDS.get(kind) if sep else None
    if cls is None:
        return CoreError(message)
    return cls(rest)


def call(name: str, handle: int, request: Any = None) -> tuple[int, Any]:
    """Run a store operation: msgpack ``request`` in, ``(return code, response)`` out.

    The GIL is released while the core runs.
    """
    lib = library()
    fn = getattr(lib, name)
    data = b"" if request is None else msgpack.packb(request, use_bin_type=True)
    out = ctypes.c_void_p()
    out_len = ctypes.c_size_t()
    rc: int = fn(handle, data, len(data), ctypes.byref(out), ctypes.byref(out_len))
    if rc < 0:
        if out.value:  # pragma: no cover - the core never returns a buffer with an error
            lib.FreeBuffer(out.value)
        check(rc, lib)
    response: Any = None
    if out.value:
        try:
            raw = ctypes.string_at(out.value, out_len.value)
        finally:
            lib.FreeBuffer(out.value)
        response = msgpack.unpackb(raw, raw=False, strict_map_key=False)
    return rc, response


def core_version() -> str:
    """Version string compiled into the core library."""
    lib = library()
    version = take_string(lib, lib.Version())
    if version is None:  # pragma: no cover - the core never returns NULL here
        raise CoreError("core returned no version")
    return version


# Exposed for tests: replace the cached library.
def _set_library(lib: Optional[ctypes.CDLL]) -> None:
    global _lib
    _lib = lib
