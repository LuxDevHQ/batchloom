"""The loop behind :meth:`App.run` and :meth:`App.run_once`.

The runtime owns a set of *services*, each run in its own thread until the runtime
stops: one per ``@topic.consume`` handler, plus the scheduler (M4). The first
exception raised by a service stops all of them and is re-raised by ``run``.
"""

from __future__ import annotations

import logging
import signal
import threading
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Callable, Optional, Protocol

from batchloom.errors import StaleGenerationError

if TYPE_CHECKING:
    from batchloom.app import App, Message

log = logging.getLogger("batchloom")

Handler = Callable[[list["Message"]], Any]


class Service(Protocol):
    @property
    def name(self) -> str: ...

    def run(self, stop: threading.Event, until_idle: bool) -> int:
        """Work until ``stop`` is set (or, with ``until_idle``, nothing is left);
        return the number of units of work done."""
        ...


@dataclass
class ConsumerService:
    """Runs one ``@topic.consume`` handler as a consumer-group member."""

    app: App
    topic: str
    group: str
    handler: Handler
    batch_size: int
    session_timeout: float
    start: str
    max_wait: float

    @property
    def name(self) -> str:
        return f"consume:{self.topic}:{self.group}:{getattr(self.handler, '__name__', '?')}"

    def run(self, stop: threading.Event, until_idle: bool) -> int:
        topic = self.app.topic(self.topic)
        done = 0
        with topic.consumer(
            self.group, session_timeout=self.session_timeout, start=self.start
        ) as consumer:
            while not stop.is_set():
                batch = consumer.poll(self.batch_size, timeout=0.0 if until_idle else self.max_wait)
                if not batch:
                    if until_idle:
                        if consumer.caught_up():
                            break
                        stop.wait(0.05)
                    continue
                self.handler(batch)
                done += len(batch)
                try:
                    consumer.commit()
                except StaleGenerationError as exc:
                    log.warning("%s: %s", self.name, exc)
        return done


class Runtime:
    def __init__(self) -> None:
        self.services: list[Service] = []
        self._stop = threading.Event()
        self._running = False
        self._lock = threading.Lock()

    def add(self, service: Service) -> None:
        with self._lock:
            if self._running:
                raise RuntimeError("cannot register handlers while the app is running")
            self.services.append(service)

    def stop(self) -> None:
        self._stop.set()

    @property
    def running(self) -> bool:
        return self._running

    def run(
        self, until_idle: bool, timeout: Optional[float], extra: Optional[list[Service]] = None
    ) -> dict[str, int]:
        with self._lock:
            if self._running:
                raise RuntimeError("the app is already running")
            self._running = True
            self._stop.clear()
        services = [*self.services, *(extra or [])]
        results: dict[str, int] = {}
        errors: list[BaseException] = []

        def target(svc: Service) -> None:
            try:
                results[svc.name] = svc.run(self._stop, until_idle)
            except BaseException as exc:
                log.error("%s failed: %r; stopping", svc.name, exc)
                errors.append(exc)
                self._stop.set()

        threads = [
            threading.Thread(target=target, args=(s,), name=f"batchloom-{s.name}", daemon=True)
            for s in services
        ]
        restore = _install_sigterm(self._stop)
        try:
            for t in threads:
                t.start()
            deadline = None if timeout is None else time.monotonic() + timeout
            try:
                while True:
                    alive = [t for t in threads if t.is_alive()]
                    if threads and not alive:
                        break
                    if deadline is not None and time.monotonic() >= deadline:
                        self._stop.set()
                    if not threads and (until_idle or self._stop.is_set()):
                        break
                    if alive:
                        alive[0].join(0.1)
                    else:
                        self._stop.wait(0.1)
            except KeyboardInterrupt:
                log.info("interrupted; stopping")
        finally:
            self._stop.set()
            for t in threads:
                t.join()
            restore()
            with self._lock:
                self._running = False
        if errors:
            raise errors[0]
        return results


def _install_sigterm(stop: threading.Event) -> Callable[[], None]:
    """Make SIGTERM stop the runtime gracefully (only possible from the main thread)."""
    if threading.current_thread() is not threading.main_thread():
        return lambda: None
    try:
        previous = signal.getsignal(signal.SIGTERM)
        signal.signal(signal.SIGTERM, lambda *_: stop.set())
    except (ValueError, OSError, AttributeError):  # pragma: no cover - unusual platforms
        return lambda: None

    def restore() -> None:
        signal.signal(signal.SIGTERM, previous)

    return restore


class MaintenanceService:
    """Enforces retention periodically while :meth:`App.run` runs."""

    name = "maintenance"
    interval = 300.0

    def __init__(self, app: App) -> None:
        self.app = app

    def run(self, stop: threading.Event, until_idle: bool) -> int:
        removed = 0
        while not stop.wait(self.interval):
            try:
                removed += self.app.enforce_retention()
            except Exception:
                log.exception("retention failed; will retry")
        return removed


class SchedulerService:
    """Runs the scheduler: creates due runs and executes claimed task attempts.

    Every ``tick_interval`` (or sooner, when an attempt finishes) it asks the store
    for work, renewing the leases of attempts still running. Attempts run in threads
    or processes (D11); their outcomes are reported with ``TaskDone``.
    """

    name = "scheduler"

    def __init__(self, app: App) -> None:
        self.app = app
        self.tick_interval = 1.0
        self.task_lease = 30.0

    def run(self, stop: threading.Event, until_idle: bool) -> int:
        import queue

        from batchloom._executor import Attempt, Key, make_attempt
        from batchloom.pipeline import Outcome

        app = self.app
        backend = app._backend
        names = app._register_pipelines()
        worker = _worker_id()
        lease_ms = max(1000, int(self.task_lease * 1000))
        inflight: dict[Key, Attempt] = {}
        done: queue.Queue[tuple[Key, Outcome]] = queue.Queue()
        finished = 0

        def report(key: Key, out: Outcome) -> None:
            nonlocal finished
            run_id, node, attempt = key
            resp = backend.sched(
                "TaskDone",
                {
                    "run_id": run_id,
                    "node": node,
                    "attempt": attempt,
                    "worker": worker,
                    "ok": out.ok,
                    "result": out.result,
                    "serializer": out.serializer,
                    "error": out.error,
                },
            )
            finished += 1
            if not out.ok:
                log.warning(
                    "task %s of run %d (attempt %d) failed:\n%s", node, run_id, attempt, out.error
                )
            elif not resp["accepted"]:
                log.warning(
                    "result of task %s of run %d came too late and was discarded", node, run_id
                )

        while True:
            stopping = stop.is_set()
            capacity = 0 if stopping else max(0, app._max_workers - len(inflight))
            resp = backend.sched(
                "SchedulerTick",
                {
                    "worker": worker,
                    "pipelines": names,
                    "capacity": capacity,
                    "lease_ms": lease_ms,
                    "renew": [{"run_id": k[0], "node": k[1], "attempt": k[2]} for k in inflight],
                },
            )
            for lost in resp["lost"]:
                key = (int(lost["run_id"]), lost["node"], int(lost["attempt"]))
                attempt_obj = inflight.pop(key, None)
                if attempt_obj is not None:
                    log.warning(
                        "lost the lease on task %s of run %d; abandoning it", key[1], key[0]
                    )
                    attempt_obj.abandon()
            for claim in resp["claims"]:
                key = (int(claim["run_id"]), claim["node"], int(claim["attempt"]))
                task = app._tasks.get(claim["task"]["task"])
                if task is None:
                    report(
                        key,
                        Outcome(
                            False,
                            error=f"task {claim['task']['task']!r} is not "
                            "registered in this process",
                        ),
                    )
                    continue
                attempt_obj = make_attempt(key, task, claim, app._executor)
                inflight[key] = attempt_obj
                attempt_obj.start(done)

            if stopping and not inflight:
                break
            if until_idle and not inflight and not resp["claims"] and resp["active"] == 0:
                break

            wait = self.tick_interval
            wake_ms = int(resp["wake_ms"] or 0)
            if wake_ms:
                wait = min(wait, max(0.0, wake_ms / 1000 - time.time()))
            if resp["claims"] and capacity == len(resp["claims"]):
                wait = 0.0  # there may be more ready work
            deadline = time.monotonic() + wait
            while True:
                # Time out attempts past their deadline.
                now = time.monotonic()
                for key, att in list(inflight.items()):
                    if att.deadline is not None and now >= att.deadline:
                        del inflight[key]
                        att.abandon()
                        report(key, Outcome(False, error=f"timed out after {att.timeout:g}s"))
                try:
                    key, out = done.get(timeout=max(0.0, min(deadline - time.monotonic(), 0.05)))
                except queue.Empty:
                    if time.monotonic() >= deadline or (stop.is_set() and not stopping):
                        break
                    continue
                if inflight.pop(key, None) is not None:
                    report(key, out)
                break  # tick again at once: downstream tasks may be ready
        return finished


def _worker_id() -> str:
    import os
    import secrets
    import socket

    host = socket.gethostname() or "host"
    return f"{host}-{os.getpid()}-{secrets.token_hex(4)}"
