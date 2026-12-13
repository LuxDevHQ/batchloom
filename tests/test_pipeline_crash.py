"""Pipelines across processes and kill -9 mid-pipeline (M4 done-when, D7, D10)."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import batchloom

WORKER = r"""
import os, sys, threading, time, batchloom

store, log = sys.argv[1], sys.argv[2]
app = batchloom.open(store)

note_lock = threading.Lock()

def note(what):
    # One file per process, written under a lock: on Windows, appends through two
    # handles (two processes, or two task threads) are not atomic and lose lines.
    with note_lock, open(f"{log}.{os.getpid()}", "a") as f:
        f.write(f"{what} {os.getpid()} {time.time_ns()}\n")

@app.task
def extract():
    note("extract")
    return list(range(10))

# A worker killed mid-task costs the task an attempt (D7), so allow one retry.
@app.task(retries=1)
def slow(rows):
    note("slow-start")
    time.sleep(float(os.environ.get("SLOW", "0")))
    note("slow-end")
    return sum(rows)

@app.task
def load(total):
    note("load")
    return total * 2

@app.pipeline
def etl():
    load(slow(extract()))

if __name__ == "__main__":
    note("ready")
    app.run(tick_interval=0.1, task_lease=1.5)
"""


def start(tmp_path: Path, slow: float) -> subprocess.Popen[bytes]:
    script = tmp_path / "worker.py"
    script.write_text(WORKER)
    env = {**os.environ, "SLOW": str(slow)}
    return subprocess.Popen(
        [sys.executable, str(script), str(tmp_path / "store"), str(tmp_path / "log.txt")], env=env
    )


def events(tmp_path: Path) -> list[tuple[str, int]]:
    """(event, pid) from every worker's log, in time order."""
    rows = [
        (int(ns), w, int(p))
        for path in tmp_path.glob("log.txt.*")
        for w, p, ns in (line.split() for line in path.read_text().splitlines())
    ]
    return [(w, p) for _, w, p in sorted(rows) if w != "ready"]


def ready(tmp_path: Path) -> int:
    """How many workers have reached ``app.run()``."""
    return sum("ready" in p.read_text() for p in tmp_path.glob("log.txt.*"))


def wait_until(cond, timeout: float = 60, detail=lambda: "") -> None:  # type: ignore[no-untyped-def]
    deadline = time.monotonic() + timeout
    while not cond():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out after {timeout}s; {detail()}")
        time.sleep(0.05)


def connect(tmp_path: Path) -> batchloom.App:
    """Open the store from the test process once a worker has registered ``etl``.

    The test process does not define the pipeline itself: it triggers it by name.
    """
    app = batchloom.open(tmp_path / "store")
    wait_until(lambda: any(p.name == "etl" for p in app.pipelines()))
    return app


def test_kill9_mid_pipeline_does_not_rerun_finished_tasks(tmp_path: Path) -> None:
    first = start(tmp_path, slow=30)
    second = None
    app = connect(tmp_path)
    try:
        rid = app.trigger("etl")
        wait_until(
            lambda: [w for w, _ in events(tmp_path)] == ["extract", "slow-start"],
            detail=lambda: f"log={events(tmp_path)} worker exit={first.poll()}",
        )
        if sys.platform == "win32":
            first.kill()
        else:
            os.kill(first.pid, signal.SIGKILL)
        first.wait()
        second = start(tmp_path, slow=0)
        wait_until(
            lambda: app.run_info(rid).done,
            detail=lambda: f"run={app.run_info(rid)} log={events(tmp_path)}",
        )
        info = app.run_info(rid)
        assert info.status == "success"
        attempts = {t.task: t.attempt for t in info.tasks}
        assert attempts == {"extract": 1, "slow": 2, "load": 1}
        assert app.result(rid, "load") == 90
        log = events(tmp_path)
        assert [w for w, _ in log].count("extract") == 1  # finished before the crash: not re-run
        # PIDs as the workers logged them (on Windows Popen.pid can be a launcher's).
        extract_pid = next(pid for w, pid in log if w == "extract")
        restarted = [pid for w, pid in log if w == "slow-start"]
        assert len(restarted) == 2
        assert restarted[0] == extract_pid  # the first worker, which was killed
        assert restarted[1] != extract_pid  # retried by the second worker
    finally:
        for p in (first, second):
            if p is not None and p.poll() is None:
                p.terminate()
                p.wait(20)
        app.close()


def test_two_schedulers_never_duplicate_runs_or_tasks(tmp_path: Path) -> None:
    procs = [start(tmp_path, slow=0.3), start(tmp_path, slow=0.3)]
    app = connect(tmp_path)
    try:
        # Both schedulers must be running before the work arrives, or one could take it all.
        wait_until(
            lambda: ready(tmp_path) == 2, detail=lambda: f"exits={[p.poll() for p in procs]}"
        )
        ids = [app.trigger("etl") for _ in range(20)]
        wait_until(
            lambda: all(app.run_info(i).done for i in ids),
            detail=lambda: f"exits={[p.poll() for p in procs]} log={events(tmp_path)[-6:]}",
        )
        assert {app.run_info(i).status for i in ids} == {"success"}
        # Each task claimed once, by one scheduler, in every run.
        assert {(t.task, t.attempt) for i in ids for t in app.run_info(i).tasks} == {
            ("extract", 1),
            ("slow", 1),
            ("load", 1),
        }
        log = events(tmp_path)
        assert [w for w, _ in log].count("extract") == 20
        assert [w for w, _ in log].count("load") == 20
        assert len({pid for _, pid in log}) == 2  # both processes did work
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait(20)
        app.close()
