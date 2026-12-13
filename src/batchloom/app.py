"""The public log API: :func:`open`, :class:`App`, :class:`Topic`."""

from __future__ import annotations

import datetime as _dt
import os
import weakref
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Iterable, Mapping, Optional, TypeVar, Union

from batchloom import _serde
from batchloom._backend import Backend, LocalBackend, WireRecord
from batchloom._runtime import ConsumerService, Runtime
from batchloom.consumer import Consumer, GroupInfo, group_info
from batchloom.errors import InvalidArgumentError

if TYPE_CHECKING:
    from batchloom._runtime import Handler

__all__ = ["App", "Message", "Record", "RecordMetadata", "Topic", "TopicInfo", "open"]

Duration = Union[_dt.timedelta, int, float]
Retention = Union[Duration, str, None]

_FOREVER = "forever"

F = TypeVar("F", bound=Callable[..., Any])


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

    # -- consumer groups -----------------------------------------------------

    def consumer(
        self,
        group: str,
        *,
        session_timeout: Duration = 10.0,
        start: str = "earliest",
        heartbeat_interval: Optional[Duration] = None,
    ) -> Consumer:
        """Join consumer group ``group`` and return the member.

        Args:
            group: the group's name. Members with the same group name share the
                topic's partitions, in this process or others.
            session_timeout: a member that sends no heartbeat for this long is
                considered dead and its partitions move to other members.
            start: where a group with no committed offset for a partition starts:
                ``"earliest"`` (the oldest retained message) or ``"latest"``
                (only messages published from now on).
            heartbeat_interval: how often the background thread heartbeats
                (default: a third of ``session_timeout``).
        """
        return Consumer(
            self,
            group,
            session_timeout=session_timeout,
            start=start,
            heartbeat_interval=heartbeat_interval,
        )

    def consume(
        self,
        group: str,
        *,
        batch_size: int = 100,
        session_timeout: Duration = 10.0,
        start: str = "earliest",
        max_wait: float = 1.0,
    ) -> Callable[[F], F]:
        """Register the decorated function as a consumer-group handler.

        The handler receives a ``list`` of up to ``batch_size`` :class:`Message`
        objects. Its offsets are committed after it returns, so a batch that raises
        (or whose process dies) is delivered again: make handlers idempotent.
        Handlers run when you call :meth:`App.run` or :meth:`App.run_once`; start
        the same program several times to share the work between processes.

        ``max_wait`` is how long one poll waits for new messages before checking
        for rebalances and stop requests.
        """
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size < 1:
            raise InvalidArgumentError("batch_size must be a positive int")
        if not isinstance(group, str) or not group:
            raise InvalidArgumentError("group must be a non-empty string")
        if start not in ("earliest", "latest"):
            raise InvalidArgumentError(f'start must be "earliest" or "latest", not {start!r}')
        session = _millis(session_timeout, "session_timeout") / 1000

        def register(fn: F) -> F:
            handler: Handler = fn
            self._app._runtime.add(
                ConsumerService(
                    app=self._app,
                    topic=self.name,
                    group=group,
                    handler=handler,
                    batch_size=batch_size,
                    session_timeout=session,
                    start=start,
                    max_wait=max_wait,
                )
            )
            return fn

        return register

    def group_info(self, group: str) -> GroupInfo:
        """Members, assignment, committed offsets and lag of consumer group ``group``.

        Raises :class:`~batchloom.errors.GroupNotFoundError` if the group never existed.
        """
        return group_info(self, group)


def _topic_info(raw: dict[str, Any]) -> TopicInfo:
    return TopicInfo(
        name=raw["name"],
        partitions=raw["partitions"],
        created_at=_serde.from_millis(raw["created_at"]),
        config={k: v for k, v in raw["config"].items() if k not in ("name", "partitions")},
        offsets=[(int(a), int(b)) for a, b in raw["offsets"]],
    )


class App:
    """An open Batchloom store. Create one with :func:`batchloom.open`.

    Use it as a context manager, or call :meth:`close`, to release the store's lock.
    """

    def __init__(self, backend: Backend) -> None:
        self._backend = backend
        self._consumers: weakref.WeakSet[Consumer] = weakref.WeakSet()
        self._runtime = Runtime()
        self._finalizer = weakref.finalize(self, _close_app, self._consumers, backend)

    @property
    def path(self) -> Path:
        return Path(self._backend.path)

    @property
    def closed(self) -> bool:
        return self._backend.closed

    def __repr__(self) -> str:
        state = "closed" if self.closed else "open"
        return f"<batchloom.App {str(self.path)!r} {state}>"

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
        for an existing topic raises :class:`~batchloom.errors.InvalidArgumentError`;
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

    def _track(self, consumer: Consumer) -> None:
        self._consumers.add(consumer)

    def groups(self) -> list[tuple[str, str]]:
        """``(group, topic)`` for every consumer group in the store."""
        return [(g, t) for g, t in self._backend.group("List", {})]

    # -- running handlers ----------------------------------------------------

    def run(self, *, timeout: Optional[float] = None) -> None:
        """Run every registered handler until :meth:`stop`, Ctrl-C or SIGTERM.

        Each ``@topic.consume`` handler runs in its own thread as a member of its
        group. If a handler raises, everything stops (uncommitted messages are
        delivered again next time) and the exception is re-raised here.
        ``timeout`` stops the app after that many seconds.
        """
        self._runtime.run(until_idle=False, timeout=timeout)

    def run_once(self, *, timeout: Optional[float] = None) -> dict[str, int]:
        """Process everything available now, then return.

        Returns the number of messages each handler processed. Useful for batch
        jobs started by cron or a CI pipeline, and in tests.
        """
        return self._runtime.run(until_idle=True, timeout=timeout)

    def stop(self) -> None:
        """Ask :meth:`run` to stop after the batches in progress. Thread-safe."""
        self._runtime.stop()

    def enforce_retention(self) -> int:
        """Delete segments past their topic's retention now; returns how many.

        Retention also runs when the store is opened, and (from M4) periodically
        inside :meth:`run`.
        """
        return self._backend.maintain()


def _close_app(consumers: weakref.WeakSet[Consumer], backend: Backend) -> None:
    for c in list(consumers):
        c.close()
    backend.close()


def open(
    path: Union[str, os.PathLike[str]],
    *,
    durability: str = "batch",
) -> App:
    """Open the store at ``path``, creating it if needed.

    Args:
        path: a directory. It is created if missing; an existing non-empty
            directory must already be a Batchloom store.
        durability: ``"batch"`` (default) syncs to disk after every publish call,
            so published records survive power loss. ``"os"`` leaves flushing to the
            operating system: faster, and records still survive a process crash,
            but recent ones can be lost on power loss.

    Any number of processes can have the same store open at once: they share
    topics and consumer groups. Use local disks only; network filesystems such as
    NFS and SMB are not supported.
    """
    if durability not in ("batch", "os"):
        raise InvalidArgumentError(f'durability must be "batch" or "os", not {durability!r}')
    return App(LocalBackend(os.fspath(path), durability))
