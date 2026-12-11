from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

import batchloom
from batchloom.cli import main


def test_version_text(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["version"]) == 0
    out = capsys.readouterr().out
    assert batchloom.__version__ in out
    assert "core" in out


def test_version_json(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["version", "--json"]) == 0
    info = json.loads(capsys.readouterr().out)
    assert info["batchloom"] == batchloom.__version__
    assert info["core"] == batchloom.core_version()
    assert set(info) == {"batchloom", "core", "python", "platform"}


def test_no_command_prints_help(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([]) == 2
    assert "usage: batchloom" in capsys.readouterr().out


def test_dash_dash_version(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["--version"])
    assert exc.value.code == 0
    assert batchloom.__version__ in capsys.readouterr().out


def test_core_failure_is_reported_without_traceback(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def broken() -> str:
        raise batchloom.errors.CoreError("kaput")

    monkeypatch.setattr(batchloom, "core_version", broken)
    assert main(["version"]) == 1
    assert "batchloom: error: kaput" in capsys.readouterr().err


def test_python_dash_m() -> None:
    out = subprocess.run(
        [sys.executable, "-m", "batchloom", "version", "--json"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert json.loads(out.stdout)["batchloom"] == batchloom.__version__


def test_console_script_installed() -> None:
    bindir = Path(sys.executable).parent
    exe = shutil.which("batchloom", path=str(bindir)) or shutil.which("batchloom")
    assert exe, "batchloom console script not found"
    out = subprocess.run([exe, "version"], capture_output=True, text=True, check=True)
    assert batchloom.__version__ in out.stdout
