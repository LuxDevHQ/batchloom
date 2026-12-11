from __future__ import annotations

import re
from importlib.metadata import version

import batchloom


def test_version_is_single_sourced_from_package_metadata() -> None:
    assert batchloom.__version__ == version("batchloom")


def test_version_looks_like_pep440() -> None:
    assert re.match(r"^\d+\.\d+\.\d+", batchloom.__version__)


def test_core_was_built_with_the_package_version() -> None:
    assert batchloom.core_version() == batchloom.__version__
