"""Consumer groups within one process (M3, D8, D9)."""

from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import Callable, Iterator

import pytest

import batchloom
from batchloom.errors import (
    GroupNotFoundError,
    InvalidArgumentError,
    StaleGenerationError,
    StoreClosedError,
)


@pytest.fixture
def app(tmp_path: Path) -> Iterator[batchloom.App]:
    a = batchloom.open(tmp_path / "store")
    yield a
    a.close()


def wait_for(cond: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not cond():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        time.sleep(0.02)


def test_single_consumer_reads_commits_and_resumes(app: batchloom.App) -> None:
    t = app.topic("t", partitions=3)
    t.publish_many(range(30))
    with t.consumer("g") as c:
        assert c.assignment == (0, 1, 2)
        got = c.poll(100)
        assert sorted(m.value for m in got) == list(range(30))
        assert c.poll(100) == []
        c.commit()
        assert sum(c.committed().values()) == 30
    t.publish_many(range(30, 35))
    with t.consumer("g") as c:
        assert sorted(m.value for m in c.poll(100, timeout=1)) == list(range(30, 35))
    # Uncommitted messages are delivered again.
    with t.consumer("g") as c:
        assert len(c.poll(100, timeout=1)) == 5


def test_start_latest_skips_old_messages_and_is_pinned(app: batchloom.App) -> None:
    t = app.topic("t")
    t.publish_many(range(5))
    with t.consumer("late", start="latest") as c:
        assert c.poll(10) == []
    t.publish(99)
    # The start position was committed, so a new member does not skip 99.
    with t.consumer("late", start="latest") as c:
        assert [m.value for m in c.poll(10, timeout=1)] == [99]


def test_groups_are_independent(app: batchloom.App) -> None:
    t = app.topic("t")
    t.publish_many(range(3))
    with t.consumer("a") as a, t.consumer("b") as b:
        assert len(a.poll(10)) == 3
        assert len(b.poll(10)) == 3


def test_rebalance_hands_partitions_over_between_batches(app: batchloom.App) -> None:
    t = app.topic("t", partitions=4)
    c1 = t.consumer("g", session_timeout=1.0)
    assert c1.assignment == (0, 1, 2, 3)
    c2 = t.consumer("g", session_timeout=1.0)
    assert c2.assignment == () and len(c2.pending) == 2
    # c1 keeps its partitions until it polls (the end of its batch)...
    wait_for(lambda: (c1.poll(1), len(c1.assignment) == 2)[1])
    # ...then c2 gets them.
    wait_for(lambda: (c2.poll(1), len(c2.assignment) == 2)[1])
    assert set(c1.assignment).isdisjoint(c2.assignment)
    info = t.group_info("g")
    assert len(info.members) == 2 and info.generation >= 2
    c1.close()
    wait_for(lambda: (c2.poll(1), c2.assignment == (0, 1, 2, 3))[1])
    c2.close()


def test_commit_after_losing_partition_is_refused(app: batchloom.App) -> None:
    t = app.topic("t", partitions=2)
    t.publish_many(batchloom.Record(i, partition=i % 2) for i in range(10))
    c1 = t.consumer("g", session_timeout=0.3, heartbeat_interval=0.1)
    assert len(c1.poll(100)) == 10
    c1._stop.set()  # simulate a hung member: heartbeats stop
    c1._hb.join()
    time.sleep(0.5)
    c2 = t.consumer("g", session_timeout=5)
    assert c2.assignment == (0, 1)  # c1 was evicted
    with pytest.raises(StaleGenerationError):
        c1.commit()
    assert len(c2.poll(100)) == 10  # redelivered: at-least-once
    c2.commit()
    c1.close()
    c2.close()


def test_evicted_member_rejoins_on_poll(app: batchloom.App) -> None:
    t = app.topic("t")
    c = t.consumer("g", session_timeout=0.3, heartbeat_interval=0.1)
    c._stop.set()
    c._hb.join()
    old = c.member_id
    time.sleep(0.5)
    c.poll(1)
    assert c.member_id != old and c.assignment == (0,)
    c.close()


def test_decorator_run_once_and_run(app: batchloom.App) -> None:
    t = app.topic("t", partitions=2)
    t.publish_many(range(250))
    seen: list[int] = []

    @t.consume(group="g", batch_size=40)
    def handle(batch: list[batchloom.Message]) -> None:
        assert len(batch) <= 40
        seen.extend(m.value for m in batch)

    assert app.run_once() == {"consume:t:g:handle": 250}
    assert sorted(seen) == list(range(250))
    assert t.group_info("g").total_lag == 0

    # run() keeps going until stopped, picking up new messages.
    runner = threading.Thread(target=app.run)
    runner.start()
    t.publish_many(range(250, 260))
    wait_for(lambda: len(seen) == 260)
    app.stop()
    runner.join(5)
    assert not runner.is_alive()
    assert t.group_info("g").members == []  # left the group on stop


def test_handler_error_stops_run_without_commit(app: batchloom.App) -> None:
    t = app.topic("t")
    t.publish_many(range(5))

    @t.consume(group="g")
    def boom(batch: list[batchloom.Message]) -> None:
        raise RuntimeError("handler failed")

    with pytest.raises(RuntimeError, match="handler failed"):
        app.run(timeout=5)
    assert t.group_info("g").committed == {}
    assert t.group_info("g").lag == {0: 5}


def test_run_timeout_returns(app: batchloom.App) -> None:
    app.topic("t").consume(group="g")(lambda batch: None)
    start = time.monotonic()
    app.run(timeout=0.3)
    assert time.monotonic() - start < 3


def test_cannot_register_while_running(app: batchloom.App) -> None:
    t = app.topic("t")
    t.consume(group="g")(lambda batch: None)
    runner = threading.Thread(target=app.run)
    runner.start()
    wait_for(lambda: app._runtime._running)
    with pytest.raises(RuntimeError):
        t.consume(group="h")(lambda batch: None)
    app.stop()
    runner.join(5)


def test_group_info_and_lag(app: batchloom.App) -> None:
    t = app.topic("t", partitions=2)
    with pytest.raises(GroupNotFoundError):
        t.group_info("nope")
    t.publish_many(batchloom.Record(i, partition=0) for i in range(4))
    with t.consumer("g") as c:
        c.poll(2)
        c.commit()
        info = t.group_info("g")
        assert info.committed == {0: 2} and info.lag == {0: 2, 1: 0}
        (member,) = info.members
        assert member.id == c.member_id and member.owned == (0, 1)
    assert app.groups() == [("g", "t")]


def test_close_app_closes_consumers(tmp_path: Path) -> None:
    app = batchloom.open(tmp_path / "s")
    c = app.topic("t").consumer("g")
    app.close()
    assert c.closed
    with pytest.raises(StoreClosedError):
        c.poll()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"start": "middle"},
        {"session_timeout": 0.01},
        {"session_timeout": 1, "heartbeat_interval": 2},
        {"session_timeout": "ten"},
    ],
)
def test_bad_consumer_arguments(app: batchloom.App, kwargs: dict[str, object]) -> None:
    with pytest.raises(InvalidArgumentError):
        app.topic("t").consumer("g", **kwargs)  # type: ignore[arg-type]


def test_bad_consume_arguments(app: batchloom.App) -> None:
    t = app.topic("t")
    with pytest.raises(InvalidArgumentError):
        t.consume(group="")
    with pytest.raises(InvalidArgumentError):
        t.consume(group="g", batch_size=0)
    with pytest.raises(InvalidArgumentError):
        t.consumer("")
    with t.consumer("g") as c, pytest.raises(InvalidArgumentError):
        c.poll(0)
