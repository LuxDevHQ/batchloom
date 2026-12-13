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

    def run(self, until_idle: bool, timeout: Optional[float]) -> dict[str, int]:
        with self._lock:
            if self._running:
                raise RuntimeError("the app is already running")
            self._running = True
            self._stop.clear()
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
            for s in self.services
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
