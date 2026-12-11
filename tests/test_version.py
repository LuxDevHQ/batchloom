from __future__ import annotations

import re
from importlib.metadata import version

import tidestream


def test_version_is_single_sourced_from_package_metadata() -> None:
    assert tidestream.__version__ == version("tidestream")


def test_version_looks_like_pep440() -> None:
    assert re.match(r"^\d+\.\d+\.\d+", tidestream.__version__)


def test_core_was_built_with_the_package_version() -> None:
    assert tidestream.core_version() == tidestream.__version__
