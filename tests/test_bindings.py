from __future__ import annotations

import ctypes
import re
from pathlib import Path
from typing import Any, Optional

import pytest

from tidestream import _bindings
from tidestream.errors import CoreError, CoreLibraryError, TidestreamError

CORE_DIR = Path(__file__).resolve().parents[1] / "core"


def go_exports() -> set[str]:
    names: set[str] = set()
    for src in CORE_DIR.glob("*.go"):
        if src.name.endswith("_test.go"):
            continue
        names.update(re.findall(r"^//export (\w+)\s*$", src.read_text(), flags=re.M))
    return names


@pytest.mark.skipif(not CORE_DIR.is_dir(), reason="Go sources not available (installed wheel)")
def test_python_declarations_match_go_exports() -> None:
    assert set(_bindings.EXPORTS) == go_exports()


def test_every_declared_export_resolves_in_the_library() -> None:
    lib = _bindings.library()
    for name in _bindings.EXPORTS:
        assert getattr(lib, name) is not None


def test_last_error_for_unknown_code_is_null() -> None:
    lib = _bindings.library()
    assert lib.LastError(-(2**40)) is None
    assert lib.LastError(0) is None


def test_free_buffer_accepts_null() -> None:
    _bindings.library().FreeBuffer(None)


def test_take_string_null_is_none() -> None:
    assert _bindings.take_string(_bindings.library(), None) is None


def test_check_passes_non_negative_codes_through() -> None:
    assert _bindings.check(0) == 0
    assert _bindings.check(7) == 7


class _FakeLib:
    """Stands in for the core: no real export can fail until M2."""

    def __init__(self, message: Optional[bytes]) -> None:
        self._buf = ctypes.create_string_buffer(message) if message is not None else None
        self.freed: list[Any] = []

    def LastError(self, code: int) -> Optional[int]:
        return ctypes.addressof(self._buf) if self._buf is not None else None

    def FreeBuffer(self, ptr: Any) -> None:
        self.freed.append(ptr)


def test_check_raises_core_error_with_core_message() -> None:
    fake = _FakeLib(b"segment is corrupt")
    with pytest.raises(CoreError, match="segment is corrupt"):
        _bindings.check(-3, fake)  # type: ignore[arg-type]
    assert len(fake.freed) == 1


def test_check_without_message() -> None:
    with pytest.raises(CoreError, match="code -9"):
        _bindings.check(-9, _FakeLib(None))  # type: ignore[arg-type]


def test_missing_library_raises_core_library_error(tmp_path: Path) -> None:
    with pytest.raises(CoreLibraryError, match="not found"):
        _bindings.open_library(tmp_path / "nope.so")


def test_invalid_library_raises_core_library_error(tmp_path: Path) -> None:
    bogus = tmp_path / "bogus.so"
    bogus.write_bytes(b"not a shared library")
    with pytest.raises(CoreLibraryError, match="could not load"):
        _bindings.open_library(bogus)


def test_musl_tls_failure_explains_alpine(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    lib = tmp_path / "_core.so"
    lib.write_bytes(b"")

    def refuse(name: str) -> None:
        raise OSError(f"Error relocating {name}: : initial-exec TLS resolves to dynamic definition")

    monkeypatch.setattr(ctypes, "CDLL", refuse)
    with pytest.raises(CoreLibraryError, match="Alpine"):
        _bindings.open_library(lib)


def test_core_library_error_is_an_import_error_and_tidestream_error() -> None:
    assert issubclass(CoreLibraryError, ImportError)
    assert issubclass(CoreLibraryError, TidestreamError)


def test_env_override_selects_library_path(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("TIDESTREAM_CORE_LIB", str(tmp_path / "x"))
    assert _bindings.library_path() == tmp_path / "x"


def test_import_does_not_load_the_core(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """`import tidestream` and `__version__` must work even if the library is unusable."""
    import subprocess
    import sys

    env = {"TIDESTREAM_CORE_LIB": str(tmp_path / "missing.so")}
    out = subprocess.run(
        [sys.executable, "-c", "import tidestream; print(tidestream.__version__)"],
        env={**__import__("os").environ, **env},
        capture_output=True,
        text=True,
        check=True,
    )
    assert out.stdout.strip()
