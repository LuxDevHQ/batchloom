"""Batchloom: streams and schedules in one import."""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _dist_version

from batchloom import errors
from batchloom._bindings import core_version
from batchloom.app import App, Message, Record, RecordMetadata, Topic, TopicInfo, open
from batchloom.consumer import Consumer, GroupInfo, GroupMemberInfo
from batchloom.pipeline import (
    Pipeline,
    PipelineInfo,
    RunContext,
    RunInfo,
    Task,
    TaskRunInfo,
    current_run,
)

try:
    __version__: str = _dist_version("batchloom")
except PackageNotFoundError:  # pragma: no cover - running from an uninstalled checkout
    __version__ = "0.0.0+unknown"

__all__ = [
    "App",
    "Consumer",
    "GroupInfo",
    "GroupMemberInfo",
    "Message",
    "Pipeline",
    "PipelineInfo",
    "Record",
    "RecordMetadata",
    "RunContext",
    "RunInfo",
    "Task",
    "TaskRunInfo",
    "Topic",
    "TopicInfo",
    "__version__",
    "core_version",
    "current_run",
    "errors",
    "open",
]
