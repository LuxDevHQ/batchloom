"""Tasks, pipelines and the scheduler in one process (M4, D10, D11)."""

from __future__ import annotations

import datetime as dt
import os
import sys
import threading
import time
from pathlib import Path
from typing import Any, Iterator

import pytest

import batchloom
from batchloom.errors import (
    InvalidArgumentError,
    PipelineNotFoundError,
    RunNotFoundError,
    TaskFailedError,
    TaskNotFoundError,
)

FAST = {"tick_interval": 0.05, "task_lease": 1.0}


@pytest.fixture
def app(tmp_path: Path) -> Iterator[batchloom.App]:
    a = batchloom.open(tmp_path / "store")
    yield a
    a.close()


def test_tracing_builds_graph_and_direct_calls_run(app: batchloom.App) -> None:
    @app.task
    def extract() -> list[int]:
        return [1, 2, 3]

    @app.task
    def transform(rows: list[int], factor: int = 1) -> list[int]:
        return [r * factor for r in rows]

    @app.task
    def merge(a: list[int], b: list[int]) -> int:
        return sum(a) + sum(b)

    @app.pipeline
    def p() -> None:
        rows = extract()
        merge(transform(rows, factor=2), {"nested": [transform(rows)]})

    assert p.tasks == ["extract", "transform", "transform_2", "merge"]
    deps = {n["id"]: n["deps"] for n in p.nodes}
    assert deps == {
        "extract": [],
        "transform": ["extract"],
        "transform_2": ["extract"],
        "merge": ["transform", "transform_2"],
    }
    assert transform([1, 2], factor=3) == [3, 6]  # outside a pipeline a task just runs


def test_misusing_a_placeholder_fails_at_registration(app: batchloom.App) -> None:
    @app.task
    def extract() -> dict[str, int]:
        return {"a": 1}

    @app.task
    def load(x: Any) -> None: ...

    with pytest.raises(InvalidArgumentError, match="placeholder"):

        @app.pipeline
        def bad() -> None:
            load(extract()["a"])

    with pytest.raises(InvalidArgumentError, match="calls no tasks"):

        @app.pipeline
        def empty() -> None:
            pass

    with pytest.raises(InvalidArgumentError, match="msgpack"):

        @app.pipeline
        def unserializable() -> None:
            load(object())

    other = batchloom.open(app.path.parent / "other")

    @other.task
    def foreign() -> None: ...

    with pytest.raises(InvalidArgumentError, match="not registered"):

        @app.pipeline
        def uses_foreign() -> None:
            foreign()

    other.close()


def test_registration_errors(app: batchloom.App) -> None:
    @app.task
    def a() -> None: ...

    with pytest.raises(InvalidArgumentError):
        app.task(name="a")(lambda: None)
    bad_task: list[dict[str, Any]] = [
        {"retries": -1},
        {"retry_delay": -1},
        {"timeout": 0},
        {"executor": "gpu"},
        {"serializer": "json"},
    ]
    for kwargs in bad_task:
        with pytest.raises(InvalidArgumentError):
            app.task(**kwargs)
    bad_pipeline: list[dict[str, Any]] = [
        {"schedule": ""},
        {"schedule": dt.timedelta(0)},
        {"timezone": 3},
    ]
    for kwargs in bad_pipeline:
        with pytest.raises(InvalidArgumentError):
            app.pipeline(**kwargs)(lambda: a())
    for schedule in ("every minute", "61 * * * *"):

        @app.pipeline(name=f"bad{len(schedule)}", schedule=schedule)
        def p() -> None:
            a()

        with pytest.raises(InvalidArgumentError):
            app.run_once(**FAST)  # registration validates the schedule in the core
        del app._pipelines[f"bad{len(schedule)}"]
    with pytest.raises(InvalidArgumentError):
        app.run_once(task_lease=0.5)


def test_run_passes_results_params_and_context(app: batchloom.App) -> None:
    seen: list[batchloom.RunContext] = []

    @app.task
    def extract() -> list[int]:
        seen.append(batchloom.current_run())
        return [1, 2, 3]

    @app.task
    def load(rows: list[int], when: dt.datetime) -> dict[str, Any]:
        return {"n": sum(rows), "when": when, "params": batchloom.current_run().params}

    when = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)

    @app.pipeline
    def etl() -> None:
        load(extract(), when=when)

    rid = app.trigger("etl", params={"day": "2026-12-13"})
    assert app.run_info(rid).status == "running"
    assert app.run_once(**FAST)["scheduler"] == 2
    info = app.run_info(rid)
    assert info.status == "success" and info.done and info.kind == "manual"
    assert [(t.task, t.status, t.attempt) for t in info.tasks] == [
        ("extract", "success", 1),
        ("load", "success", 1),
    ]
    assert app.result(rid, "load") == {"n": 6, "when": when, "params": {"day": "2026-12-13"}}
    ctx = seen[0]
    assert (ctx.pipeline, ctx.run_id, ctx.task, ctx.attempt) == ("etl", rid, "extract", 1)
    assert info.params == {"day": "2026-12-13"}
    with pytest.raises(RuntimeError):
        batchloom.current_run()


def test_retries_then_failure_skips_downstream(app: batchloom.App) -> None:
    calls = []

    @app.task(retries=2, retry_delay=0.05)
    def flaky() -> int:
        calls.append(batchloom.current_run().attempt)
        raise ValueError("nope")

    @app.task
    def after(x: int) -> int:
        return x

    @app.pipeline
    def p() -> None:
        after(flaky())

    rid = app.trigger("p")
    app.run_once(**FAST)
    assert calls == [1, 2, 3]
    info = app.run_info(rid)
    assert info.status == "failed"
    assert [t.status for t in info.tasks] == ["failed", "skipped"]
    assert "ValueError: nope" in info.tasks[0].error
    with pytest.raises(TaskFailedError) as exc:
        app.result(rid, "flaky")
    assert "ValueError" in exc.value.error
    with pytest.raises(TaskFailedError):
        app.result(rid, "after")
    with pytest.raises(TaskNotFoundError):
        app.result(rid, "missing")
    with pytest.raises(RunNotFoundError):
        app.run_info(rid + 100)


def test_retry_then_success(app: batchloom.App) -> None:
    @app.task(retries=1, retry_delay=0)
    def once_flaky() -> str:
        if batchloom.current_run().attempt == 1:
            raise RuntimeError("first attempt fails")
        return "ok"

    @app.pipeline
    def p() -> None:
        once_flaky()

    rid = p.trigger()
    app.run_once(**FAST)
    assert app.result(rid, "once_flaky") == "ok"
    assert app.run_info(rid).tasks[0].attempt == 2


def test_result_serializers(app: batchloom.App) -> None:
    @app.task
    def bad_result() -> object:
        return {1, 2}

    @app.task(serializer="pickle")
    def pickled() -> set[int]:
        return {1, 2}

    @app.task
    def consume(s: set[int]) -> int:
        return len(s)

    @app.pipeline
    def p() -> None:
        bad_result()
        consume(pickled())

    rid = app.trigger("p")
    app.run_once(**FAST)
    info = app.run_info(rid)
    status = {t.task: t.status for t in info.tasks}
    assert status == {"bad_result": "failed", "pickled": "success", "consume": "success"}
    assert 'serializer="pickle"' in info.tasks[0].error
    assert app.result(rid, "pickled") == {1, 2}
    assert app.result(rid, "consume") == 2


def test_large_result_round_trip(app: batchloom.App) -> None:
    @app.task
    def big() -> bytes:
        return os.urandom(600_000)

    @app.task
    def size(b: bytes) -> int:
        return len(b)

    @app.pipeline
    def p() -> None:
        size(big())

    rid = app.trigger("p")
    app.run_once(**FAST)
    assert app.result(rid, "size") == 600_000
    assert list((app.path / "results").rglob("*.bin"))


def test_thread_timeout_abandons_attempt(app: batchloom.App) -> None:
    release = threading.Event()

    @app.task(timeout=0.2)
    def slow() -> str:
        release.wait(10)
        return "too late"

    @app.pipeline
    def p() -> None:
        slow()

    rid = app.trigger("p")
    start = time.monotonic()
    app.run_once(**FAST)
    assert time.monotonic() - start < 5
    release.set()
    info = app.run_info(rid)
    assert info.status == "failed" and "timed out after 0.2s" in info.tasks[0].error


def test_trigger_key_dedupes_and_unknown_pipeline(app: batchloom.App) -> None:
    @app.task
    def a() -> None: ...

    @app.pipeline
    def p() -> None:
        a()

    assert app.trigger("p", key="2026-12-13") == app.trigger("p", key="2026-12-13")
    assert app.trigger("p") != app.trigger("p")
    with pytest.raises(PipelineNotFoundError):
        app.trigger("nope")
    assert [r.status for r in app.runs("p")] == ["running"] * 3
    app.run_once(**FAST)
    assert [r.status for r in app.runs("p", status="success")] == ["success"] * 3
    assert app.runs("p", status="failed") == []
    with pytest.raises(InvalidArgumentError):
        app.runs(status="done")


def test_scheduled_pipeline_runs_on_its_schedule(app: batchloom.App) -> None:
    ticks: list[dt.datetime] = []

    @app.task
    def beat() -> None:
        ticks.append(batchloom.current_run().logical_time)

    @app.pipeline(schedule=dt.timedelta(seconds=1))
    def heartbeat() -> None:
        beat()

    (info,) = app.pipelines()
    assert info.schedule == "@every 1s" and info.next_run is not None
    app.run(timeout=3.5, **FAST)
    assert 2 <= len(ticks) <= 4
    assert all(t.microsecond == 0 for t in ticks)  # slots are whole seconds
    runs = app.runs("heartbeat")
    assert {r.kind for r in runs} == {"schedule"}
    assert len({r.logical_time for r in runs}) == len(runs)


def test_pipeline_called_directly_runs_inline(app: batchloom.App) -> None:
    out: list[int] = []

    @app.task
    def one() -> int:
        return 1

    @app.task
    def keep(x: int) -> None:
        out.append(x)

    @app.pipeline
    def p() -> None:
        keep(one())

    p()
    assert out == [1]
    assert app.runs() == []


def test_cannot_register_while_running(app: batchloom.App) -> None:
    @app.task
    def a() -> None: ...

    @app.pipeline(schedule="@hourly")
    def p() -> None:
        a()

    runner = threading.Thread(target=app.run, kwargs=FAST)
    runner.start()
    deadline = time.monotonic() + 5
    while not app._runtime.running and time.monotonic() < deadline:
        time.sleep(0.01)
    with pytest.raises(RuntimeError):
        app.task(lambda: None)
    app.stop()
    runner.join(5)
    assert not runner.is_alive()


def test_bad_open_arguments(tmp_path: Path) -> None:
    with pytest.raises(InvalidArgumentError):
        batchloom.open(tmp_path / "s", executor="gpu")
    with pytest.raises(InvalidArgumentError):
        batchloom.open(tmp_path / "s", max_workers=0)


PROCESS_SCRIPT = r"""
import os, sys, time, batchloom

app = batchloom.open(sys.argv[1], executor="process")
pidfile = sys.argv[2]

@app.task
def where() -> int:
    return os.getpid()

@app.task(timeout=0.5)
def hang() -> None:
    with open(pidfile, "w") as f:
        f.write(str(os.getpid()))
    time.sleep(60)

@app.task(executor="thread")
def in_thread() -> int:
    return os.getpid()

@app.pipeline
def p():
    where()
    hang()
    in_thread()

if __name__ == "__main__":
    rid = app.trigger("p")
    app.run_once(tick_interval=0.05, task_lease=1.0, timeout=60)
    info = app.run_info(rid)
    status = {t.task: t.status for t in info.tasks}
    print(status["where"], status["hang"], status["in_thread"])
    print(app.result(rid, "where") != os.getpid(), app.result(rid, "in_thread") == os.getpid())
    print("timed out" in info.tasks[1].error)
    app.close()
"""


def test_process_executor_and_timeout_terminates(tmp_path: Path) -> None:
    script = tmp_path / "proc.py"
    script.write_text(PROCESS_SCRIPT)
    pidfile = tmp_path / "hang.pid"
    out = subprocess_run(script, str(tmp_path / "store"), str(pidfile))
    assert out.split() == ["success", "failed", "success", "True", "True", "True"]
    if sys.platform != "win32":
        pid = int(pidfile.read_text())
        deadline = time.monotonic() + 5
        while _alive(pid) and time.monotonic() < deadline:
            time.sleep(0.05)
        assert not _alive(pid), "timed-out task process was not terminated"


GUARDLESS = r"""
import sys, batchloom
app = batchloom.open(sys.argv[1], executor="process")

@app.task
def t() -> int:
    return 1

@app.pipeline
def p():
    t()

rid = app.trigger("p")
app.run_once(tick_interval=0.05, task_lease=1.0, timeout=30)
print(app.run_info(rid).status)
print(app.run_info(rid).tasks[0].error.strip().splitlines()[-1])
print(len(app.runs()))
"""


def test_process_executor_without_main_guard_explains(tmp_path: Path) -> None:
    script = tmp_path / "noguard.py"
    script.write_text(GUARDLESS)
    out = subprocess_run(script, str(tmp_path / "store"))
    lines = out.splitlines()
    assert lines[0] == "failed"
    assert "__main__" in lines[1]
    assert lines[2] == "1"  # the worker process did not trigger runs of its own


def subprocess_run(script: Path, *args: str) -> str:
    import subprocess

    proc = subprocess.run(
        [sys.executable, str(script), *args], capture_output=True, text=True, timeout=120
    )
    assert proc.returncode == 0, proc.stderr
    return proc.stdout


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True
