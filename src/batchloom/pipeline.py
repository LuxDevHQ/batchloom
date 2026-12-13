"""Tasks and pipelines (DECISIONS.md D10).

``@app.task`` wraps a function. Called normally, it just runs. Called inside an
``@app.pipeline`` body while the pipeline is being *traced*, it does not run:
it returns a placeholder, and placeholders passed as arguments to other tasks
become the edges of the pipeline's graph. So::

    @app.pipeline(schedule="0 * * * *")
    def hourly():
        load(transform(extract()))

registers the graph ``extract -> transform -> load``. The scheduler then runs each
task once its inputs are ready, passing results between them through the store.
"""

from __future__ import annotations

import contextvars
import datetime as _dt
import pickle
import threading
import traceback
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Callable, Generic, Optional, TypeVar, Union

import msgpack

from batchloom import _serde
from batchloom.errors import InvalidArgumentError

if TYPE_CHECKING:
    from batchloom.app import App

__all__ = [
    "Pipeline",
    "PipelineInfo",
    "RunContext",
    "RunInfo",
    "Task",
    "TaskRunInfo",
    "current_run",
]

R = TypeVar("R")

SERIALIZERS = ("msgpack", "pickle")
EXECUTORS = ("thread", "process")

# msgpack extension type marking a placeholder inside stored task arguments.
_REF_EXT = 42


# -- run context ---------------------------------------------------------------


@dataclass(frozen=True)
class RunContext:
    """Describes the task attempt being executed; see :func:`current_run`."""

    pipeline: str
    run_id: int
    task: str
    attempt: int
    kind: str
    logical_time: _dt.datetime
    params: Any


_current: contextvars.ContextVar[Optional[RunContext]] = contextvars.ContextVar(
    "batchloom_run", default=None
)


def current_run() -> RunContext:
    """The pipeline run the calling task belongs to.

    ``logical_time`` is the schedule slot a scheduled run is for (or the trigger time
    of a manual run), and ``params`` are the ``params`` given to :meth:`App.trigger`.
    Raises ``RuntimeError`` when called outside a task run by the scheduler.
    """
    ctx = _current.get()
    if ctx is None:
        raise RuntimeError("current_run() is only available inside a task run by the scheduler")
    return ctx


# -- tracing ---------------------------------------------------------------------


class _Graph:
    def __init__(self) -> None:
        self.nodes: list[dict[str, Any]] = []
        self.counts: dict[str, int] = {}


_tracing = threading.local()


def _active_graph() -> Optional[_Graph]:
    return getattr(_tracing, "graph", None)


class TaskRef:
    """The placeholder a task call returns while a pipeline is being traced.

    It stands for the task's future result. It can only be passed to other tasks
    (directly or inside lists, tuples and dicts); anything else raises.
    """

    __slots__ = ("node",)

    def __init__(self, node: str) -> None:
        self.node = node

    def __repr__(self) -> str:
        return f"<result of task {self.node!r}>"

    def _misuse(self, *_: Any, **__: Any) -> Any:
        raise InvalidArgumentError(
            f"{self!r} is a placeholder: inside a pipeline, task results can only be "
            "passed to other tasks. Do the work inside a task instead."
        )

    __getitem__ = __iter__ = __bool__ = __len__ = __getattr__ = __add__ = __eq__ = _misuse
    __hash__ = None  # type: ignore[assignment]


def _encode_args(args: tuple[Any, ...], kwargs: dict[str, Any]) -> tuple[bytes, list[str]]:
    deps: list[str] = []

    def default(obj: Any) -> Any:
        if isinstance(obj, TaskRef):
            if obj.node not in deps:
                deps.append(obj.node)
            return msgpack.ExtType(_REF_EXT, obj.node.encode())
        if isinstance(obj, _dt.datetime):
            raise TypeError("naive datetime (use a timezone-aware one)")
        raise TypeError(f"{type(obj).__name__} is not msgpack-serializable")

    try:
        data: bytes = msgpack.packb(
            [list(args), kwargs], use_bin_type=True, datetime=True, default=default
        )
    except (TypeError, ValueError) as exc:
        raise InvalidArgumentError(
            f"pipeline arguments must be task results or msgpack-serializable constants: {exc}"
        ) from exc
    return data, deps


def _decode_args(data: bytes, inputs: dict[str, Any]) -> tuple[list[Any], dict[str, Any]]:
    def ext_hook(code: int, payload: bytes) -> Any:
        if code == _REF_EXT:
            return inputs[payload.decode()]
        return msgpack.ExtType(code, payload)

    args, kwargs = msgpack.unpackb(
        data, raw=False, strict_map_key=False, timestamp=3, ext_hook=ext_hook
    )
    return list(args), dict(kwargs)


# -- results -----------------------------------------------------------------------


def serialize_result(value: Any, serializer: str) -> bytes:
    if serializer == "pickle":
        return pickle.dumps(value, protocol=5)
    try:
        return _serde._pack(value)
    except InvalidArgumentError as exc:
        raise InvalidArgumentError(
            f"{exc} Return msgpack-friendly data, or declare the task with "
            '@app.task(serializer="pickle").'
        ) from None


def deserialize_result(data: bytes, serializer: str) -> Any:
    if serializer == "pickle":
        # Only results of tasks that opted in with serializer="pickle" are pickled
        # (D10); they come from this store, written by this application's own tasks.
        return pickle.loads(data)
    return _serde._unpack(data)


# -- tasks ---------------------------------------------------------------------------


class Task(Generic[R]):
    """A function registered with :meth:`App.task`."""

    def __init__(
        self,
        app: App,
        fn: Callable[..., R],
        *,
        name: str,
        retries: int,
        retry_delay: float,
        timeout: Optional[float],
        executor: Optional[str],
        serializer: str,
    ) -> None:
        self.app = app
        self.fn = fn
        self.name = name
        self.retries = retries
        self.retry_delay = retry_delay
        self.timeout = timeout
        self.executor = executor
        self.serializer = serializer
        self.module = fn.__module__
        self.qualname = fn.__qualname__
        self.__doc__ = fn.__doc__
        self.__wrapped__ = fn

    def __repr__(self) -> str:
        return f"<Task {self.name!r}>"

    def __call__(self, *args: Any, **kwargs: Any) -> R:
        graph = _active_graph()
        if graph is None:
            return self.fn(*args, **kwargs)
        n = graph.counts.get(self.name, 0) + 1
        graph.counts[self.name] = n
        node = self.name if n == 1 else f"{self.name}_{n}"
        data, deps = _encode_args(args, kwargs)
        graph.nodes.append(
            {
                "id": node,
                "task": self.name,
                "deps": deps,
                "args": data,
                "retries": self.retries,
                "retry_delay_ms": int(self.retry_delay * 1000),
                "timeout_ms": 0 if self.timeout is None else int(self.timeout * 1000),
            }
        )
        return TaskRef(node)  # type: ignore[return-value]


# -- pipelines -----------------------------------------------------------------------


class Pipeline:
    """A pipeline registered with :meth:`App.pipeline`.

    Calling it runs the body directly in this thread, with every task executed
    inline: handy in tests. :meth:`trigger` starts a scheduled-style run instead.
    """

    def __init__(
        self,
        app: App,
        fn: Callable[[], Any],
        *,
        name: str,
        schedule: str,
        timezone: str,
        catchup: bool,
    ) -> None:
        self.app = app
        self.fn = fn
        self.name = name
        self.schedule = schedule
        self.timezone = timezone
        self.catchup = catchup
        self.__doc__ = fn.__doc__
        self.__wrapped__ = fn
        self.nodes = self._trace()

    def __repr__(self) -> str:
        return f"<Pipeline {self.name!r} tasks={[n['id'] for n in self.nodes]}>"

    def _trace(self) -> list[dict[str, Any]]:
        if _active_graph() is not None:
            raise InvalidArgumentError("pipelines cannot be defined inside another pipeline")
        graph = _Graph()
        _tracing.graph = graph
        try:
            self.fn()
        finally:
            _tracing.graph = None
        if not graph.nodes:
            raise InvalidArgumentError(f"pipeline {self.name!r} calls no tasks")
        for n in graph.nodes:
            task = self.app._tasks.get(n["task"])
            if task is None:
                raise InvalidArgumentError(
                    f"pipeline {self.name!r} calls task {n['task']!r}, which is not "
                    "registered with this app"
                )
        return graph.nodes

    @property
    def tasks(self) -> list[str]:
        """The pipeline's task nodes, in dependency order."""
        return [n["id"] for n in self.nodes]

    def definition(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "schedule": self.schedule,
            "timezone": self.timezone,
            "catchup": self.catchup,
            "trigger": "",
            "nodes": self.nodes,
        }

    def __call__(self) -> Any:
        return self.fn()

    def trigger(self, *, params: Any = None, key: Optional[str] = None) -> int:
        """Start a run now; see :meth:`App.trigger`."""
        return self.app.trigger(self.name, params=params, key=key)


# -- execution of one attempt ------------------------------------------------------


@dataclass
class Outcome:
    ok: bool
    result: bytes = b""
    serializer: str = "msgpack"
    error: str = ""


def execute(task: Task[Any], claim: dict[str, Any]) -> Outcome:
    """Run one claimed attempt of ``task`` and serialize its result."""
    params = claim.get("params")
    ctx = RunContext(
        pipeline=claim["pipeline"],
        run_id=int(claim["run_id"]),
        task=claim["node"],
        attempt=int(claim["attempt"]),
        kind=claim["kind"],
        logical_time=_serde.from_millis(int(claim["logical_ms"])),
        params=None if not params else _serde._unpack(params),
    )
    token = _current.set(ctx)
    try:
        inputs = {
            node: deserialize_result(r["data"], r["serializer"])
            for node, r in (claim.get("inputs") or {}).items()
        }
        args, kwargs = _decode_args(claim["task"]["args"], inputs)
        value = task.fn(*args, **kwargs)
        return Outcome(True, serialize_result(value, task.serializer), task.serializer)
    except BaseException:
        return Outcome(False, error=traceback.format_exc(limit=20))
    finally:
        _current.reset(token)


# -- inspection ----------------------------------------------------------------------


@dataclass(frozen=True)
class TaskRunInfo:
    """One task of a run."""

    task: str
    #: The task's name; differs from ``task`` when a pipeline calls a task twice
    #: (nodes ``extract`` and ``extract_2`` both run task ``extract``).
    function: str
    status: str
    attempt: int
    started_at: Optional[_dt.datetime]
    finished_at: Optional[_dt.datetime]
    error: str


@dataclass(frozen=True)
class RunInfo:
    """One pipeline run, from :meth:`App.runs` or :meth:`App.run_info`."""

    id: int
    pipeline: str
    #: ``"schedule"``, ``"manual"``, ``"trigger"`` or ``"backfill"``.
    kind: str
    #: ``"running"``, ``"success"`` or ``"failed"``.
    status: str
    logical_time: _dt.datetime
    created_at: _dt.datetime
    finished_at: Optional[_dt.datetime]
    params: Any
    tasks: list[TaskRunInfo] = field(default_factory=list)

    @property
    def done(self) -> bool:
        return self.status != "running"


def _opt_time(ms: int) -> Optional[_dt.datetime]:
    return _serde.from_millis(ms) if ms else None


def run_info_from_wire(raw: dict[str, Any]) -> RunInfo:
    params = raw.get("params")
    return RunInfo(
        id=int(raw["id"]),
        pipeline=raw["pipeline"],
        kind=raw["kind"],
        status=raw["status"],
        logical_time=_serde.from_millis(int(raw["logical_ms"])),
        created_at=_serde.from_millis(int(raw["created_ms"])),
        finished_at=_opt_time(int(raw["finished_ms"])),
        params=None if not params else _serde._unpack(params),
        tasks=[
            TaskRunInfo(
                task=t["node"],
                function=t["task"],
                status=t["status"],
                attempt=int(t["attempt"]),
                started_at=_opt_time(int(t["started_ms"])),
                finished_at=_opt_time(int(t["finished_ms"])),
                error=t["error"],
            )
            for t in raw["tasks"] or []
        ],
    )


@dataclass(frozen=True)
class PipelineInfo:
    """A pipeline registered in the store, from :meth:`App.pipelines`."""

    name: str
    schedule: Optional[str]
    timezone: str
    catchup: bool
    tasks: list[str]
    #: When the next scheduled run is due (``None`` for unscheduled pipelines).
    next_run: Optional[_dt.datetime]
    updated_at: _dt.datetime


def pipeline_info_from_wire(raw: dict[str, Any]) -> PipelineInfo:
    d = raw["def"]
    return PipelineInfo(
        name=d["name"],
        schedule=d["schedule"] or None,
        timezone=d["timezone"] or "UTC",
        catchup=bool(d["catchup"]),
        tasks=[n["id"] for n in d["nodes"] or []],
        next_run=_opt_time(int(raw["next_due_ms"])),
        updated_at=_serde.from_millis(int(raw["updated_ms"])),
    )


def schedule_spec(schedule: Union[str, _dt.timedelta, None]) -> str:
    if schedule is None:
        return ""
    if isinstance(schedule, _dt.timedelta):
        sec = schedule.total_seconds()
        if sec < 1:
            raise InvalidArgumentError("a timedelta schedule must be at least 1 second")
        return f"@every {sec:g}s"
    if not isinstance(schedule, str) or not schedule.strip():
        raise InvalidArgumentError("schedule must be a cron string or a timedelta")
    return schedule.strip()


def timezone_name(tz: Any) -> str:
    if tz is None:
        return "UTC"
    if isinstance(tz, str):
        return tz
    key = getattr(tz, "key", None)  # zoneinfo.ZoneInfo
    if isinstance(key, str):
        return key
    if tz is _dt.timezone.utc:
        return "UTC"
    raise InvalidArgumentError(
        "timezone must be an IANA name such as 'Africa/Nairobi' or a zoneinfo.ZoneInfo"
    )
