"""Running task attempts in threads or processes, with timeouts (DECISIONS.md D11).

Thread attempts cannot be stopped: on timeout they are reported as failed and
abandoned, and whatever they return later is discarded. Process attempts run in a
freshly *spawned* interpreter (forking a process that has the Go runtime loaded is
unsafe) and are terminated on timeout.
"""

from __future__ import annotations

import importlib
import multiprocessing
import os
import queue
import threading
import time
from typing import TYPE_CHECKING, Any, Optional

from batchloom.pipeline import Outcome, Task, execute

if TYPE_CHECKING:
    from multiprocessing.connection import Connection
    from multiprocessing.process import BaseProcess

#: Set in the environment of task processes, so App.run can refuse to start there.
CHILD_ENV = "BATCHLOOM_TASK_PROCESS"

Key = tuple[int, str, int]  # (run_id, node, attempt)

_spawn_lock = threading.Lock()


def _resolve(module: str, qualname: str) -> Task[Any]:
    obj: Any = importlib.import_module(module)
    for part in qualname.split("."):
        obj = getattr(obj, part)
    if not isinstance(obj, Task):
        raise TypeError(f"{module}.{qualname} is not a batchloom task")
    return obj


def _process_main(conn: Connection, module: str, qualname: str, claim: dict[str, Any]) -> None:
    try:
        task = _resolve(module, qualname)
        out = execute(task, claim)
    except BaseException as exc:  # the task could not even be found
        out = Outcome(
            False,
            error=f"could not load task {module}.{qualname} in a worker process: {exc!r}. "
            "Process tasks must be importable: define them at module level, and guard "
            "the code that starts the app with `if __name__ == '__main__':`.",
        )
    conn.send((out.ok, out.result, out.serializer, out.error))
    conn.close()


class Attempt:
    """One running attempt. ``done`` receives ``(key, Outcome)`` when it finishes."""

    def __init__(self, key: Key, task: Task[Any], claim: dict[str, Any], timeout: Optional[float]):
        self.key = key
        self.task = task
        self.claim = claim
        self.deadline = None if not timeout else time.monotonic() + timeout
        self.timeout = timeout
        self.abandoned = False

    def start(self, done: queue.Queue[tuple[Key, Outcome]]) -> None:
        raise NotImplementedError

    def abandon(self) -> None:
        self.abandoned = True


class ThreadAttempt(Attempt):
    def start(self, done: queue.Queue[tuple[Key, Outcome]]) -> None:
        def target() -> None:
            out = execute(self.task, self.claim)
            if not self.abandoned:
                done.put((self.key, out))

        threading.Thread(
            target=target, name=f"batchloom-task-{self.task.name}", daemon=True
        ).start()


class ProcessAttempt(Attempt):
    proc: Optional[BaseProcess] = None

    def start(self, done: queue.Queue[tuple[Key, Outcome]]) -> None:
        ctx = multiprocessing.get_context("spawn")
        parent, child = ctx.Pipe(duplex=False)
        proc = ctx.Process(
            target=_process_main,
            args=(child, self.task.module, self.task.qualname, self.claim),
            name=f"batchloom-task-{self.task.name}",
            daemon=True,
        )
        with _spawn_lock:  # the child inherits this environment variable
            os.environ[CHILD_ENV] = "1"
            try:
                proc.start()
            finally:
                os.environ.pop(CHILD_ENV, None)
        child.close()
        self.proc = proc

        def watch() -> None:
            out: Optional[Outcome] = None
            try:
                # Don't block in recv(): on Windows the child's end of the pipe is a
                # handle duplicated in *this* process until the child unpickles it, so
                # a child that dies while importing the main module never closes it and
                # recv() would wait forever. Watch the process instead.
                while not parent.poll(0.1):
                    if not proc.is_alive() and not parent.poll(0):
                        raise EOFError
                ok, result, serializer, error = parent.recv()
                out = Outcome(ok, result, serializer, error)
            except (EOFError, OSError):
                pass
            finally:
                parent.close()
            proc.join()
            if out is None:
                out = Outcome(
                    False,
                    error=f"task process exited with code {proc.exitcode} before reporting a "
                    "result (see its output above). If your program starts the app or "
                    "triggers runs at import time, put that code under "
                    "`if __name__ == '__main__':`.",
                )
            if not self.abandoned:
                done.put((self.key, out))

        threading.Thread(
            target=watch, name=f"batchloom-watch-{self.task.name}", daemon=True
        ).start()

    def abandon(self) -> None:
        super().abandon()
        if self.proc is not None and self.proc.is_alive():
            self.proc.terminate()


def make_attempt(
    key: Key, task: Task[Any], claim: dict[str, Any], default_executor: str
) -> Attempt:
    timeout_ms = int(claim["task"].get("timeout_ms") or 0)
    timeout = timeout_ms / 1000 if timeout_ms else None
    kind = task.executor or default_executor
    cls = ProcessAttempt if kind == "process" else ThreadAttempt
    return cls(key, task, claim, timeout)
