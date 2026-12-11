from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

import tidelog
from tidelog.cli import main


def test_version_text(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["version"]) == 0
    out = capsys.readouterr().out
    assert tidelog.__version__ in out
    assert "core" in out


def test_version_json(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["version", "--json"]) == 0
    info = json.loads(capsys.readouterr().out)
    assert info["tidelog"] == tidelog.__version__
    assert info["core"] == tidelog.core_version()
    assert set(info) == {"tidelog", "core", "python", "platform"}


def test_no_command_prints_help(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([]) == 2
    assert "usage: tidelog" in capsys.readouterr().out


def test_dash_dash_version(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["--version"])
    assert exc.value.code == 0
    assert tidelog.__version__ in capsys.readouterr().out


def test_core_failure_is_reported_without_traceback(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def broken() -> str:
        raise tidelog.errors.CoreError("kaput")

    monkeypatch.setattr(tidelog, "core_version", broken)
    assert main(["version"]) == 1
    assert "tidelog: error: kaput" in capsys.readouterr().err


def test_python_dash_m() -> None:
    out = subprocess.run(
        [sys.executable, "-m", "tidelog", "version", "--json"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert json.loads(out.stdout)["tidelog"] == tidelog.__version__


def test_console_script_installed() -> None:
    bindir = Path(sys.executable).parent
    exe = shutil.which("tidelog", path=str(bindir)) or shutil.which("tidelog")
    assert exe, "tidelog console script not found"
    out = subprocess.run([exe, "version"], capture_output=True, text=True, check=True)
    assert tidelog.__version__ in out.stdout
