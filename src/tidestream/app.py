"""The public log API: :func:`open`, :class:`App`, :class:`Topic`."""

from __future__ import annotations

import datetime as _dt
import os
import weakref
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional, Union

from tidestream import _serde
from tidestream._backend import Backend, LocalBackend, WireRecord
from tidestream.errors import InvalidArgumentError

__all__ = ["App", "Message", "Record", "RecordMetadata", "Topic", "TopicInfo", "open"]

Duration = Union[_dt.timedelta, int, float]
Retention = Union[Duration, str, None]

_FOREVER = "forever"


@dataclass(frozen=True)
class Record:
    """A value with optional key, headers, partition and timestamp (for ``publish_many``)."""

    value: Any
    key: _serde.Key = None
    headers: Optional[Mapping[str, _serde.HeaderValue]] = None
    partition: Optional[int] = None
    timestamp: Union[_dt.datetime, int, None] = None


@dataclass(frozen=True)
class RecordMetadata:
    """Where a published record was stored."""

    topic: str
    partition: int
    offset: int
    timestamp_ms: int

    @property
    def timestamp(self) -> _dt.datetime:
        return _serde.from_millis(self.timestamp_ms)


@dataclass(frozen=True)
class Message:
    """A record read back from a topic."""

    topic: str
    partition: int
    offset: int
    timestamp_ms: int
    key: _serde.Key
    value: Any
    headers: dict[str, _serde.HeaderValue] = field(default_factory=dict)

    @property
    def timestamp(self) -> _dt.datetime:
        """The record's timestamp as a timezone-aware UTC datetime."""
        return _serde.from_millis(self.timestamp_ms)


@dataclass(frozen=True)
class TopicInfo:
    name: str
    partitions: int
    created_at: _dt.datetime
    config: dict[str, int]
    #: ``(start, end)`` per partition: the first retained offset and the next offset
    #: to be written. ``end - start`` is the number of records retained.
    offsets: list[tuple[int, int]]


def _millis(value: Duration, what: str) -> int:
    if isinstance(value, _dt.timedelta):
        ms = int(value.total_seconds() * 1000)
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        ms = int(value * 1000)
    else:
        raise InvalidArgumentError(f"{what} must be a timedelta or a number of seconds")
    if ms <= 0:
        raise InvalidArgumentError(f"{what} must be positive")
    return ms


def _retention_ms(value: Retention) -> int:
    if value is None:
        return 0  # core default (7 days)
    if value == _FOREVER:
        return -1
    if isinstance(value, str):
        raise InvalidArgumentError(f"retention must be a duration or {_FOREVER!r}, not {value!r}")
    return _millis(value, "retention")


class Topic:
    """A named, partitioned, append-only log. Get one with :meth:`App.topic`."""

    def __init__(self, app: App, info: TopicInfo) -> None:
        self._app = app
        self._backend = app._backend
        self.name = info.name
        self.partitions = info.partitions

    def __repr__(self) -> str:
        return f"<Topic {self.name!r} partitions={self.partitions}>"

    @staticmethod
    def _wire(
        value: Any,
        key: _serde.Key,
        headers: Optional[Mapping[str, _serde.HeaderValue]],
        partition: Optional[int],
        timestamp: Union[_dt.datetime, int, None],
    ) -> WireRecord:
        data, vattr = _serde.encode_value(value)
        kdata, kattr = _serde.encode_key(key)
        if partition is not None and (isinstance(partition, bool) or partition < 0):
            raise InvalidArgumentError(f"partition must be a non-negative int, not {partition!r}")
        return [
            -1 if partition is None else partition,
            _serde.to_millis(timestamp),
            vattr | kattr,
            kdata,
            _serde.encode_headers(headers),
            data,
        ]

    def publish(
        self,
        value: Any,
        *,
        key: _serde.Key = None,
        headers: Optional[Mapping[str, _serde.HeaderValue]] = None,
        partition: Optional[int] = None,
        timestamp: Union[_dt.datetime, int, None] = None,
    ) -> RecordMetadata:
        """Append one record and return where it was stored.

        ``bytes`` values are stored as-is; other values are serialized with msgpack.
        Without an explicit ``partition``, records with the same ``key`` always go to
        the same partition, and keyless records are spread round-robin.
        With the default ``durability="batch"`` the record is on stable storage when
        this returns.
        """
        return self._append([self._wire(value, key, headers, partition, timestamp)])[0]

    def publish_many(self, records: Iterable[Any]) -> list[RecordMetadata]:
        """Append many records in one call (and one fsync per partition).

        Each item is either a plain value or a :class:`Record` carrying a key,
        headers, partition or timestamp.
        """
        wire = [
            self._wire(r.value, r.key, r.headers, r.partition, r.timestamp)
            if isinstance(r, Record)
            else self._wire(r, None, None, None, None)
            for r in records
        ]
        if not wire:
            return []
        return self._append(wire)

    def _append(self, wire: list[WireRecord]) -> list[RecordMetadata]:
        done = self._backend.append(self.name, wire)
        return [RecordMetadata(self.name, p, o, ts) for p, o, ts in done]

    def poll(
        self,
        partition: int = 0,
        offset: int = 0,
        *,
        max_records: int = 500,
        max_bytes: int = 8 * 1024 * 1024,
    ) -> list[Message]:
        """Read up to ``max_records`` messages from ``partition``, starting at ``offset``.

        If ``offset`` has already been removed by retention, reading starts at the
        first retained offset. An empty list means there is nothing at or after
        ``offset`` yet. To continue, poll again from ``messages[-1].offset + 1``.
        At least one message is returned when one is available, even if it is
        larger than ``max_bytes``.
        """
        if max_records < 1:
            raise InvalidArgumentError("max_records must be at least 1")
        resp = self._backend.poll(self.name, partition, offset, max_records, max_bytes)
        return [
            Message(
                topic=self.name,
                partition=partition,
                offset=off,
                timestamp_ms=ts,
                key=_serde.decode_key(key, attrs),
                value=_serde.decode_value(value, attrs),
                headers=_serde.decode_headers(headers),
            )
            for off, ts, attrs, key, headers, value in resp["records"]
        ]

    def info(self) -> TopicInfo:
        """Configuration and current offsets."""
        return _topic_info(self._backend.topic_info(self.name))

    def offsets(self) -> list[tuple[int, int]]:
        """``(start, end)`` for each partition; see :attr:`TopicInfo.offsets`."""
        return self.info().offsets


def _topic_info(raw: dict[str, Any]) -> TopicInfo:
    return TopicInfo(
        name=raw["name"],
        partitions=raw["partitions"],
        created_at=_serde.from_millis(raw["created_at"]),
        config={k: v for k, v in raw["config"].items() if k not in ("name", "partitions")},
        offsets=[(int(a), int(b)) for a, b in raw["offsets"]],
    )


class App:
    """An open Tidestream store. Create one with :func:`tidestream.open`.

    Use it as a context manager, or call :meth:`close`, to release the store's lock.
    """

    def __init__(self, backend: Backend) -> None:
        self._backend = backend
        self._finalizer = weakref.finalize(self, backend.close)

    @property
    def path(self) -> Path:
        return Path(self._backend.path)

    @property
    def closed(self) -> bool:
        return self._backend.closed

    def __repr__(self) -> str:
        state = "closed" if self.closed else "open"
        return f"<tidestream.App {str(self.path)!r} {state}>"

    def __enter__(self) -> App:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        """Flush and close the store. Safe to call more than once."""
        self._finalizer()

    def topic(
        self,
        name: str,
        *,
        partitions: Optional[int] = None,
        retention: Retention = None,
        retention_bytes: Optional[int] = None,
        segment_bytes: Optional[int] = None,
        segment_age: Optional[Duration] = None,
    ) -> Topic:
        """Get a topic, creating it on first use.

        Settings apply when the topic is created. Asking for different settings
        for an existing topic raises :class:`~tidestream.errors.InvalidArgumentError`;
        leave them out to get the topic as it is.

        Args:
            partitions: number of partitions (default 1). Cannot be changed later.
            retention: how long records are kept: a ``timedelta``, seconds, or
                ``"forever"`` (default 7 days). Whole segments are deleted, so
                records can outlive this by up to ``segment_age``.
            retention_bytes: maximum size of each partition, or ``None`` for no limit.
            segment_bytes: size at which a partition starts a new segment file (default 64 MiB).
            segment_age: age at which a partition starts a new segment file (default 7 days).
        """
        requested: dict[str, int] = {}
        if partitions is not None:
            if isinstance(partitions, bool) or not isinstance(partitions, int) or partitions < 1:
                raise InvalidArgumentError("partitions must be a positive int")
            requested["partitions"] = partitions
        if retention is not None:
            requested["retention_ms"] = _retention_ms(retention)
        if retention_bytes is not None:
            if retention_bytes <= 0:
                raise InvalidArgumentError(
                    "retention_bytes must be positive (or None for no limit)"
                )
            requested["retention_bytes"] = retention_bytes
        if segment_bytes is not None:
            requested["segment_bytes"] = segment_bytes
        if segment_age is not None:
            requested["segment_ms"] = _millis(segment_age, "segment_age")

        raw = self._backend.topic_create({"name": name, **requested}, True)
        info = _topic_info(raw)
        current = {"partitions": info.partitions, **info.config}
        changed = {k: v for k, v in requested.items() if current.get(k) != v}
        if changed:
            desc = ", ".join(f"{k}={current.get(k)} (asked {v})" for k, v in changed.items())
            raise InvalidArgumentError(
                f"topic {name!r} already exists with different settings: {desc}. "
                "Changing topic settings is not supported in v0.1."
            )
        return Topic(self, info)

    def topics(self) -> list[str]:
        """Names of all topics, sorted."""
        return self._backend.topic_list()

    def enforce_retention(self) -> int:
        """Delete segments past their topic's retention now; returns how many.

        Retention also runs when the store is opened, and (from M4) periodically
        inside :meth:`run`.
        """
        return self._backend.maintain()


def open(
    path: Union[str, os.PathLike[str]],
    *,
    durability: str = "batch",
) -> App:
    """Open the store at ``path``, creating it if needed.

    Args:
        path: a directory. It is created if missing; an existing non-empty
            directory must already be a Tidestream store.
        durability: ``"batch"`` (default) syncs to disk after every publish call,
            so published records survive power loss. ``"os"`` leaves flushing to the
            operating system: faster, and records still survive a process crash,
            but recent ones can be lost on power loss.

    Only one :class:`App` can have a store open at a time; a second open raises
    :class:`~tidestream.errors.StoreLockedError`.
    """
    if durability not in ("batch", "os"):
        raise InvalidArgumentError(f'durability must be "batch" or "os", not {durability!r}')
    return App(LocalBackend(os.fspath(path), durability))
