"""Hatch build hook: compile the Go core into a C shared library and ship it in the wheel.

The wheel is tagged ``py3-none-<platform>`` (DECISIONS.md D2): the library is loaded with
ctypes and uses no CPython C API, so one wheel per platform serves every Python version.

Environment variables:
    GO                         Path to the go executable (default: ``go`` on PATH).
    GOARCH                     Target architecture for cross builds (``amd64``, ``arm64``).
    MACOSX_DEPLOYMENT_TARGET   Minimum macOS version (default ``13.0``, what current Go supports).
    TIDESTREAM_SKIP_CORE_BUILD If ``1``, reuse an existing src/tidestream/_core.* (CI convenience).
"""

from __future__ import annotations

import os
import platform
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

ROOT = Path(__file__).parent
CORE_DIR = ROOT / "core"
PKG_DIR = ROOT / "src" / "tidestream"
# A plain str, so type checkers do not treat other-platform branches as unreachable.
PLATFORM: str = sys.platform

_GOARCH_TO_MACHINE = {"amd64": "x86_64", "arm64": "arm64", "386": "i686"}
_MACHINE_TO_GOARCH = {
    "x86_64": "amd64",
    "amd64": "amd64",
    "arm64": "arm64",
    "aarch64": "arm64",
    "i686": "386",
    "x86": "386",
}


def library_filename() -> str:
    if PLATFORM == "win32":
        return "_core.dll"
    if PLATFORM == "darwin":
        return "_core.dylib"
    return "_core.so"


def target_goarch() -> str:
    env = os.environ.get("GOARCH")
    if env:
        return env
    # cibuildwheel cross-builds macOS x86_64 wheels on arm64 by setting ARCHFLAGS.
    archflags = os.environ.get("ARCHFLAGS", "").split()
    if PLATFORM == "darwin" and "-arch" in archflags:
        arches = {archflags[i + 1] for i, a in enumerate(archflags[:-1]) if a == "-arch"}
        if len(arches) != 1:
            raise RuntimeError(f"universal2 builds are not supported (ARCHFLAGS={archflags})")
        return _MACHINE_TO_GOARCH[arches.pop()]
    machine = platform.machine().lower()
    try:
        return _MACHINE_TO_GOARCH[machine]
    except KeyError:
        raise RuntimeError(f"unsupported machine architecture: {machine!r}") from None


def platform_tag(goarch: str) -> str:
    if PLATFORM == "darwin":
        target = os.environ.get("MACOSX_DEPLOYMENT_TARGET", "13.0")
        major, _, minor = target.partition(".")
        return f"macosx_{major}_{minor or '0'}_{_GOARCH_TO_MACHINE.get(goarch, goarch)}"
    if PLATFORM == "win32":
        return {"amd64": "win_amd64", "arm64": "win_arm64", "386": "win32"}[goarch]
    # Linux: a plain linux_<arch> tag; cibuildwheel's auditwheel step retags it as manylinux.
    linux_machine = {"amd64": "x86_64", "arm64": "aarch64", "386": "i686"}
    return f"linux_{linux_machine.get(goarch, goarch)}"


def build_core(version: str, goarch: str) -> Path:
    """Run ``go build -buildmode=c-shared`` and place the library in src/tidestream."""
    out = PKG_DIR / library_filename()
    if os.environ.get("TIDESTREAM_SKIP_CORE_BUILD") == "1" and out.exists():
        return out

    go = os.environ.get("GO") or shutil.which("go")
    if not go:
        raise RuntimeError(
            "Building tidestream from source needs Go 1.26 or newer on PATH "
            "(or set GO=/path/to/go). "
            "Released wheels already contain the compiled core."
        )

    env = dict(os.environ, CGO_ENABLED="1", GOARCH=goarch)
    if PLATFORM == "darwin":
        target = env.setdefault("MACOSX_DEPLOYMENT_TARGET", "13.0")
        arch = _GOARCH_TO_MACHINE.get(goarch, goarch)
        flags = f"-mmacosx-version-min={target} -arch {arch}"
        env["CGO_CFLAGS"] = f"{env.get('CGO_CFLAGS', '')} {flags}".strip()
        env["CGO_LDFLAGS"] = f"{env.get('CGO_LDFLAGS', '')} {flags}".strip()

    with tempfile.TemporaryDirectory() as tmp:
        built = Path(tmp) / library_filename()
        cmd = [
            go,
            "build",
            "-buildmode=c-shared",
            "-trimpath",
            "-ldflags",
            f"-s -w -X main.version={version}",
            "-o",
            str(built),
            ".",
        ]
        subprocess.run(cmd, cwd=CORE_DIR, env=env, check=True)
        out.unlink(missing_ok=True)
        shutil.copy2(built, out)
    return out


class CustomBuildHook(BuildHookInterface):  # type: ignore[misc]
    PLUGIN_NAME = "custom"

    def initialize(self, version: str, build_data: dict[str, Any]) -> None:
        if self.target_name != "wheel":
            return
        goarch = target_goarch()
        lib = build_core(self.metadata.version, goarch)
        build_data["pure_python"] = False
        build_data["tag"] = f"py3-none-{platform_tag(goarch)}"
        if version == "standard":
            # The library is git-ignored, so it must be included explicitly.
            build_data["force_include"][str(lib)] = f"tidestream/{lib.name}"
