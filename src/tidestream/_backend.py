"""Backends behind :class:`tidestream.App` (DECISIONS.md D13).

Public classes talk only to the :class:`Backend` protocol. v0.1 ships
:class:`LocalBackend`, which drives the Go core in-process through ctypes; a future
network backend (``tidestream.connect(url)``) can implement the same protocol.
"""

from __future__ import annotations

import threading
from typing import Any, Optional, Protocol

from tidestream import _bindings
from tidestream.errors import StoreClosedError

# One wire record: [partition, timestamp_ms, attributes, key|None, headers, value]
WireRecord = list[Any]


class Backend(Protocol):
    @property
    def path(self) -> str: ...

    @property
    def closed(self) -> bool: ...

    def close(self) -> None: ...

    def topic_create(self, config: dict[str, Any], if_not_exists: bool) -> dict[str, Any]: ...

    def topic_info(self, name: str) -> dict[str, Any]: ...

    def topic_list(self) -> list[str]: ...

    def append(self, topic: str, records: list[WireRecord]) -> list[list[int]]: ...

    def poll(
        self, topic: str, partition: int, offset: int, max_records: int, max_bytes: int
    ) -> dict[str, Any]: ...

    def maintain(self) -> int: ...


class LocalBackend:
    """A store opened in this process through the Go core."""

    def __init__(self, path: str, durability: str) -> None:
        handle, resp = _bindings.call("StoreOpen", 0, {"path": path, "durability": durability})
        self._handle: Optional[int] = handle
        self._path: str = resp["path"]
        self._lock = threading.Lock()

    @property
    def path(self) -> str:
        return self._path

    @property
    def closed(self) -> bool:
        return self._handle is None

    def _h(self) -> int:
        h = self._handle
        if h is None:
            raise StoreClosedError(f"store {self._path} is closed")
        return h

    def close(self) -> None:
        with self._lock:
            h, self._handle = self._handle, None
        if h is not None:
            _bindings.call("StoreClose", h)

    def topic_create(self, config: dict[str, Any], if_not_exists: bool) -> dict[str, Any]:
        _, info = _bindings.call(
            "TopicCreate", self._h(), {**config, "if_not_exists": if_not_exists}
        )
        return dict(info)

    def topic_info(self, name: str) -> dict[str, Any]:
        _, info = _bindings.call("TopicInfo", self._h(), {"name": name})
        return dict(info)

    def topic_list(self) -> list[str]:
        _, names = _bindings.call("TopicList", self._h())
        return list(names or [])

    def append(self, topic: str, records: list[WireRecord]) -> list[list[int]]:
        _, done = _bindings.call("LogAppend", self._h(), {"topic": topic, "records": records})
        return list(done or [])

    def poll(
        self, topic: str, partition: int, offset: int, max_records: int, max_bytes: int
    ) -> dict[str, Any]:
        _, resp = _bindings.call(
            "LogPoll",
            self._h(),
            {
                "topic": topic,
                "partition": partition,
                "offset": offset,
                "max_records": max_records,
                "max_bytes": max_bytes,
            },
        )
        return dict(resp)

    def maintain(self) -> int:
        n, _ = _bindings.call("StoreMaintain", self._h())
        return n
