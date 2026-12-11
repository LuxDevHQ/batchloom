from __future__ import annotations

import re
from importlib.metadata import version

import tidelog


def test_version_is_single_sourced_from_package_metadata() -> None:
    assert tidelog.__version__ == version("tidelog")


def test_version_looks_like_pep440() -> None:
    assert re.match(r"^\d+\.\d+\.\d+", tidelog.__version__)


def test_core_was_built_with_the_package_version() -> None:
    assert tidelog.core_version() == tidelog.__version__
