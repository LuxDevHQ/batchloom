"""The public log API: :func:`open`, :class:`App`, :class:`Topic`."""

from __future__ import annotations

import datetime as _dt
import os
import weakref
from dataclasses import dataclass, field
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Iterable,
    Mapping,
    Optional,
    TypeVar,
    Union,
    overload,
)

from batchloom import _serde
from batchloom._backend import Backend, LocalBackend, WireRecord
from batchloom._runtime import ConsumerService, MaintenanceService, Runtime, SchedulerService
from batchloom.consumer import Consumer, GroupInfo, group_info
from batchloom.errors import (
    InvalidArgumentError,
    RunNotFoundError,
    TaskFailedError,
    TaskNotFoundError,
)
from batchloom.pipeline import (
    EXECUTORS,
    SERIALIZERS,
    Pipeline,
    PipelineInfo,
    RunInfo,
    Task,
    deserialize_result,
    pipeline_info_from_wire,
    run_info_from_wire,
    schedule_spec,
    timezone_name,
)

if TYPE_CHECKING:
    from batchloom._runtime import Handler

__all__ = ["App", "Message", "Record", "RecordMetadata", "Topic", "TopicInfo", "open"]

Duration = Union[_dt.timedelta, int, float]
Retention = Union[Duration, str, None]

_FOREVER = "forever"

F = TypeVar("F", bound=Callable[..., Any])
R = TypeVar("R")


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

    def __init__(self, backend: Backend, executor: str = "thread", max_workers: int = 4) -> None:
        self._backend = backend
        self._executor = executor
        self._max_workers = max_workers
        self._consumers: weakref.WeakSet[Consumer] = weakref.WeakSet()
        self._runtime = Runtime()
        self._tasks: dict[str, Task[Any]] = {}
        self._pipelines: dict[str, Pipeline] = {}
        self._scheduler = SchedulerService(self)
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

    # -- tasks and pipelines --------------------------------------------------

    @overload
    def task(self, fn: Callable[..., R], /) -> Task[R]: ...

    @overload
    def task(
        self,
        fn: None = None,
        /,
        *,
        name: Optional[str] = None,
        retries: int = 0,
        retry_delay: Duration = 1.0,
        timeout: Optional[Duration] = None,
        executor: Optional[str] = None,
        serializer: str = "msgpack",
    ) -> Callable[[Callable[..., R]], Task[R]]: ...

    def task(
        self,
        fn: Optional[Callable[..., Any]] = None,
        /,
        *,
        name: Optional[str] = None,
        retries: int = 0,
        retry_delay: Duration = 1.0,
        timeout: Optional[Duration] = None,
        executor: Optional[str] = None,
        serializer: str = "msgpack",
    ) -> Any:
        """Register a task: use as ``@app.task`` or ``@app.task(...)``.

        Called directly, a task just runs its function. Called inside a pipeline
        body, it becomes a step of the pipeline (see :meth:`pipeline`).

        Args:
            name: defaults to the function's name; must be unique in the app.
            retries: how many times a failed attempt is retried.
            retry_delay: wait before each retry (seconds or ``timedelta``).
            timeout: an attempt running longer than this fails. Process tasks are
                terminated; thread tasks cannot be stopped, so they are abandoned and
                whatever they return later is discarded.
            executor: ``"thread"`` or ``"process"``; defaults to the app's executor.
            serializer: how the result is stored and passed on: ``"msgpack"``
                (default) or ``"pickle"`` for arbitrary Python objects. Unpickling can
                run code, so use pickle only for data your own tasks produce.
        """
        if isinstance(retries, bool) or not isinstance(retries, int) or retries < 0:
            raise InvalidArgumentError("retries must be a non-negative int")
        delay = 0.0 if retry_delay in (0, 0.0) else _millis(retry_delay, "retry_delay") / 1000
        limit = None if timeout is None else _millis(timeout, "timeout") / 1000
        if executor is not None and executor not in EXECUTORS:
            raise InvalidArgumentError(f'executor must be "thread" or "process", not {executor!r}')
        if serializer not in SERIALIZERS:
            raise InvalidArgumentError(
                f'serializer must be "msgpack" or "pickle", not {serializer!r}'
            )

        def register(f: Callable[..., Any]) -> Task[Any]:
            task_name = name or f.__name__
            if task_name in self._tasks:
                raise InvalidArgumentError(f"a task named {task_name!r} is already registered")
            if self._runtime.running:
                raise RuntimeError("cannot register tasks while the app is running")
            t = Task(
                self,
                f,
                name=task_name,
                retries=retries,
                retry_delay=delay,
                timeout=limit,
                executor=executor,
                serializer=serializer,
            )
            self._tasks[task_name] = t
            return t

        return register(fn) if fn is not None else register

    @overload
    def pipeline(self, fn: Callable[[], Any], /) -> Pipeline: ...

    @overload
    def pipeline(
        self,
        fn: None = None,
        /,
        *,
        name: Optional[str] = None,
        schedule: Union[str, _dt.timedelta, None] = None,
        timezone: Any = "UTC",
        catchup: bool = False,
    ) -> Callable[[Callable[[], Any]], Pipeline]: ...

    def pipeline(
        self,
        fn: Optional[Callable[[], Any]] = None,
        /,
        *,
        name: Optional[str] = None,
        schedule: Union[str, _dt.timedelta, None] = None,
        timezone: Any = "UTC",
        catchup: bool = False,
    ) -> Any:
        """Register a pipeline: use as ``@app.pipeline`` or ``@app.pipeline(...)``.

        The body is run once, right away, to record which tasks it calls and how
        their results flow; it must only call tasks and pass their results on.

        Args:
            schedule: a 5-field cron string (``"0 * * * *"``), an alias such as
                ``"@daily"``, ``"@every 15m"``, or a ``timedelta``. ``None`` means the
                pipeline only runs when triggered.
            timezone: the IANA timezone cron times are in (default UTC).
            catchup: if the scheduler was not running when slots came due, run
                every missed slot (``True``) or only the latest one (default).
        """
        spec = schedule_spec(schedule)
        tz = timezone_name(timezone)

        def register(f: Callable[[], Any]) -> Pipeline:
            pname = name or f.__name__
            if pname in self._pipelines:
                raise InvalidArgumentError(f"a pipeline named {pname!r} is already registered")
            if self._runtime.running:
                raise RuntimeError("cannot register pipelines while the app is running")
            p = Pipeline(self, f, name=pname, schedule=spec, timezone=tz, catchup=bool(catchup))
            self._pipelines[pname] = p
            return p

        return register(fn) if fn is not None else register

    def _register_pipelines(self) -> list[str]:
        """Store this app's pipeline definitions; returns their names."""
        defs = [p.definition() for p in self._pipelines.values()]
        if defs:
            self._backend.sched("SchedulerRegister", {"pipelines": defs})
        return list(self._pipelines)

    def trigger(self, pipeline: str, *, params: Any = None, key: Optional[str] = None) -> int:
        """Start a run of ``pipeline`` now and return its id.

        The run is executed by :meth:`run` or :meth:`run_once`, in this process or
        any other one that has the pipeline registered. Tasks can read ``params``
        with :func:`batchloom.current_run`. With ``key``, triggering again with the
        same key returns the existing run instead of starting another.
        """
        _refuse_in_task_process("App.trigger()")
        self._register_pipelines()
        packed = b"" if params is None else _serde._pack(params)
        resp = self._backend.sched(
            "RunTrigger",
            {
                "pipeline": pipeline,
                "kind": "manual",
                "params": packed,
                "dedupe": "" if key is None else f"manual:{pipeline}:{key}",
            },
        )
        return int(resp["id"])

    def runs(
        self, pipeline: Optional[str] = None, *, status: Optional[str] = None, limit: int = 20
    ) -> list[RunInfo]:
        """Recent runs, newest first. Finished runs are kept for 30 days."""
        if status not in (None, "running", "success", "failed"):
            raise InvalidArgumentError('status must be "running", "success" or "failed"')
        raw = self._backend.sched(
            "RunsList", {"pipeline": pipeline or "", "status": status or "", "limit": limit}
        )
        return [run_info_from_wire(r) for r in raw or []]

    def run_info(self, run_id: int) -> RunInfo:
        """One run and the state of each of its tasks."""
        raw = self._backend.sched("RunsList", {"id": run_id, "limit": 1})
        if not raw:
            raise RunNotFoundError(f"no run with id {run_id}")
        return run_info_from_wire(raw[0])

    def result(self, run_id: int, task: str) -> Any:
        """The value a task returned in a run.

        Raises :class:`~batchloom.errors.TaskFailedError` if the task failed or was
        skipped, and :class:`~batchloom.errors.InvalidArgumentError` if it has not
        finished yet.
        """
        info = self.run_info(run_id)
        match = [t for t in info.tasks if t.task == task]
        if not match:
            raise TaskNotFoundError(f"run {run_id} has no task {task!r}")
        t = match[0]
        if t.status in ("failed", "skipped"):
            raise TaskFailedError(f"task {task!r} of run {run_id} {t.status}", t.error)
        if t.status != "success":
            raise InvalidArgumentError(
                f"task {task!r} of run {run_id} has not finished ({t.status})"
            )
        raw = self._backend.sched("RunResult", {"run_id": run_id, "node": task})
        return deserialize_result(raw["data"], raw["serializer"])

    def pipelines(self) -> list[PipelineInfo]:
        """Pipelines registered in the store (by any process), by name."""
        self._register_pipelines()
        return [pipeline_info_from_wire(p) for p in self._backend.sched("PipelineList", {}) or []]

    # -- running handlers ----------------------------------------------------

    def _services(self, maintenance: bool) -> list[Any]:
        services: list[Any] = []
        if self._pipelines:
            services.append(self._scheduler)
        if maintenance:
            services.append(MaintenanceService(self))
        return services

    def run(
        self,
        *,
        timeout: Optional[float] = None,
        task_lease: float = 30.0,
        tick_interval: float = 1.0,
    ) -> None:
        """Run the scheduler and every consumer handler until :meth:`stop`, Ctrl-C
        or SIGTERM.

        Each ``@topic.consume`` handler runs in its own thread as a member of its
        group, and scheduled pipelines start when they are due. If a consumer
        handler raises, everything stops and the exception is re-raised here
        (uncommitted messages are delivered again next time); a failing task only
        fails its attempt. Retention is enforced every 5 minutes.

        Args:
            timeout: stop after this many seconds.
            task_lease: how long a task attempt stays claimed without a renewal. If
                this process dies, its unfinished tasks are retried by another one
                after at most this long.
            tick_interval: how often the scheduler checks for due work.
        """
        _refuse_in_task_process()
        self._configure_scheduler(task_lease, tick_interval)
        self._runtime.run(until_idle=False, timeout=timeout, extra=self._services(True))

    def run_once(
        self,
        *,
        timeout: Optional[float] = None,
        task_lease: float = 30.0,
        tick_interval: float = 1.0,
    ) -> dict[str, int]:
        """Process everything available now, then return.

        Consumers read until they are caught up. The scheduler starts runs for
        schedule slots that came due since it last ran, and waits until every
        unfinished run of this app's pipelines has finished. Returns how many
        messages each handler processed (and, under ``"scheduler"``, how many task
        attempts finished). Useful for batch jobs started by cron, and in tests.
        """
        _refuse_in_task_process("App.run_once()")
        self._configure_scheduler(task_lease, tick_interval)
        return self._runtime.run(until_idle=True, timeout=timeout, extra=self._services(False))

    def _configure_scheduler(self, task_lease: float, tick_interval: float) -> None:
        if task_lease < 1:
            raise InvalidArgumentError("task_lease must be at least 1 second")
        if tick_interval <= 0 or tick_interval > task_lease / 3:
            raise InvalidArgumentError("tick_interval must be positive and at most task_lease / 3")
        self._scheduler.task_lease = task_lease
        self._scheduler.tick_interval = tick_interval

    def stop(self) -> None:
        """Ask :meth:`run` to stop after the batches in progress. Thread-safe."""
        self._runtime.stop()

    def enforce_retention(self) -> int:
        """Delete segments past their topic's retention now; returns how many.

        Retention also runs when the store is opened, and every 5 minutes inside
        :meth:`run`.
        """
        return self._backend.maintain()


def _refuse_in_task_process(what: str = "App.run()") -> None:
    from batchloom._executor import CHILD_ENV

    if os.environ.get(CHILD_ENV):
        raise RuntimeError(
            f"{what} was called inside a task worker process, which imports your program "
            'to find the task. Programs that use executor="process" must start the app '
            'and trigger runs under `if __name__ == "__main__":`.'
        )


def _close_app(consumers: weakref.WeakSet[Consumer], backend: Backend) -> None:
    for c in list(consumers):
        c.close()
    backend.close()


def open(
    path: Union[str, os.PathLike[str]],
    *,
    durability: str = "batch",
    executor: str = "thread",
    max_workers: int = 4,
) -> App:
    """Open the store at ``path``, creating it if needed.

    Args:
        path: a directory. It is created if missing; an existing non-empty
            directory must already be a Batchloom store.
        durability: ``"batch"`` (default) syncs to disk after every publish call,
            so published records survive power loss. ``"os"`` leaves flushing to the
            operating system: faster, and records still survive a process crash,
            but recent ones can be lost on power loss.
        executor: where tasks run by default: ``"thread"`` or ``"process"``
            (each attempt in a fresh process, which can be stopped on timeout).
        max_workers: how many task attempts this process runs at once.

    Any number of processes can have the same store open at once: they share
    topics and consumer groups. Use local disks only; network filesystems such as
    NFS and SMB are not supported.
    """
    if durability not in ("batch", "os"):
        raise InvalidArgumentError(f'durability must be "batch" or "os", not {durability!r}')
    if executor not in EXECUTORS:
        raise InvalidArgumentError(f'executor must be "thread" or "process", not {executor!r}')
    if isinstance(max_workers, bool) or not isinstance(max_workers, int) or max_workers < 1:
        raise InvalidArgumentError("max_workers must be a positive int")
    return App(LocalBackend(os.fspath(path), durability), executor, max_workers)
