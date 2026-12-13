"""Consumer groups across processes, including kill -9 (M3 done-when, D8, D9)."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from collections import defaultdict
from pathlib import Path

import pytest

import batchloom

WORKER = r"""
import os, sys, time, batchloom
store, out = sys.argv[1], sys.argv[2]
app = batchloom.open(store)
t = app.topic("jobs", partitions=6)
log = open(out, "a", buffering=1)

@t.consume(group="workers", batch_size=25, session_timeout=1.0, max_wait=0.1)
def work(batch):
    start = time.time()
    time.sleep(0.01)
    end = time.time()
    parts = {}
    for m in batch:
        parts.setdefault(m.partition, []).append(m.offset)
    for p, offs in parts.items():
        log.write(f"{os.getpid()} {p} {start:.6f} {end:.6f} {' '.join(map(str, offs))}\n")

app.run()
"""

N_PARTITIONS = 6

Row = tuple[int, int, float, float, list[int]]


def start_workers(tmp_path: Path, n: int) -> list[subprocess.Popen[bytes]]:
    script = tmp_path / "worker.py"
    script.write_text(WORKER)
    return [
        subprocess.Popen(
            [sys.executable, str(script), str(tmp_path / "store"), str(tmp_path / f"w{i}.log")]
        )
        for i in range(n)
    ]


def read_logs(tmp_path: Path) -> list[Row]:
    rows = []
    for f in tmp_path.glob("w*.log"):
        for line in f.read_text().splitlines():
            pid, p, start, end, *offs = line.split()
            rows.append((int(pid), int(p), float(start), float(end), [int(o) for o in offs]))
    return rows


def wait_lag_zero(app: batchloom.App, timeout: float = 60) -> None:
    t = app.topic("jobs")
    deadline = time.monotonic() + timeout
    while True:
        try:
            info = t.group_info("workers")
            if info.total_lag == 0 and info.members:
                return
        except batchloom.errors.GroupNotFoundError:
            pass
        if time.monotonic() > deadline:
            raise AssertionError("group did not catch up")
        time.sleep(0.1)


def check(rows: list[Row], total_per_partition: dict[int, int]) -> None:
    # Every message processed at least once.
    seen: dict[int, set[int]] = defaultdict(set)
    for _, p, _, _, offs in rows:
        seen[p].update(offs)
    for p, n in total_per_partition.items():
        assert seen[p] == set(range(n)), f"partition {p} missing {set(range(n)) - seen[p]}"
    # No partition processed by two processes at the same time.
    by_partition: dict[int, list[tuple[float, float, int]]] = defaultdict(list)
    for pid, p, start, end, _ in rows:
        by_partition[p].append((start, end, pid))
    for p, spans in by_partition.items():
        spans.sort()
        for (s1, e1, pid1), (s2, _e2, pid2) in zip(spans, spans[1:]):
            if pid1 != pid2:
                assert s2 >= e1, (
                    f"partition {p}: pid {pid1} [{s1},{e1}] overlaps pid {pid2} at {s2}"
                )


def stop(procs: list[subprocess.Popen[bytes]]) -> None:
    for p in procs:
        if p.poll() is None:
            p.terminate()
    for p in procs:
        p.wait(20)


@pytest.mark.parametrize("workers", [2, 3])
def test_workers_share_partitions(tmp_path: Path, workers: int) -> None:
    app = batchloom.open(tmp_path / "store")
    t = app.topic("jobs", partitions=N_PARTITIONS)
    procs = start_workers(tmp_path, workers)
    try:
        for i in range(30):
            t.publish_many(batchloom.Record(i * 20 + j, key=str(j)) for j in range(20))
            time.sleep(0.02)
        wait_lag_zero(app)
        totals = {p: end for p, (_, end) in enumerate(t.offsets())}
        info = t.group_info("workers")
        assert len(info.members) == workers
        owned = [p for m in info.members for p in m.owned]
        assert sorted(owned) == list(range(N_PARTITIONS))  # each partition owned exactly once
    finally:
        stop(procs)
    rows = read_logs(tmp_path)
    check(rows, totals)
    assert len({pid for pid, *_ in rows}) == workers  # the work really was shared
    app.close()


def test_kill9_member_work_moves_and_commits_survive(tmp_path: Path) -> None:
    app = batchloom.open(tmp_path / "store")
    t = app.topic("jobs", partitions=N_PARTITIONS)
    procs = start_workers(tmp_path, 3)
    try:
        t.publish_many(range(600))
        time.sleep(1.0)
        victim = procs[0]
        if sys.platform == "win32":
            victim.kill()
        else:
            os.kill(victim.pid, signal.SIGKILL)
        victim.wait()
        t.publish_many(range(600, 1200))
        wait_lag_zero(app)
        info = t.group_info("workers")
        assert len(info.members) == 2
        assert sorted(p for m in info.members for p in m.owned) == list(range(N_PARTITIONS))
        totals = {p: end for p, (_, end) in enumerate(t.offsets())}
    finally:
        stop(procs)
    check(read_logs(tmp_path), totals)
    # Committed offsets survived the crash and the restarts: nothing is left to do.
    assert t.group_info("workers").committed == totals
    app.close()
