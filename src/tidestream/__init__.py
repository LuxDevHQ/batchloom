"""Tidestream: streams and schedules in one import."""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _dist_version

from tidestream import errors
from tidestream._bindings import core_version
from tidestream.app import App, Message, Record, RecordMetadata, Topic, TopicInfo, open

try:
    __version__: str = _dist_version("tidestream")
except PackageNotFoundError:  # pragma: no cover - running from an uninstalled checkout
    __version__ = "0.0.0+unknown"

__all__ = [
    "App",
    "Message",
    "Record",
    "RecordMetadata",
    "Topic",
    "TopicInfo",
    "__version__",
    "core_version",
    "errors",
    "open",
]
