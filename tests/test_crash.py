"""Crash safety: kill -9 a publisher mid-append, then reopen (D7)."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

import batchloom

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="SIGKILL is POSIX-only")

PUBLISHER = r"""
import sys, batchloom
app = batchloom.open(sys.argv[1], durability=sys.argv[2])
t = app.topic("t", partitions=2, segment_bytes=16384)
i = 0
while True:
    batch = [batchloom.Record({"i": i + j, "pad": "x" * 200}, partition=(i + j) % 2)
             for j in range(20)]
    t.publish_many(batch)
    i += 20
    # Acknowledged: the call returned, so these records must survive.
    sys.stdout.write(f"{i}\n")
    sys.stdout.flush()
"""


@pytest.mark.parametrize("durability", ["batch", "os"])
@pytest.mark.parametrize("delay", [0.3, 0.7])
def test_kill9_mid_append_keeps_acknowledged_records(
    tmp_path: Path, durability: str, delay: float
) -> None:
    store = tmp_path / "store"
    proc = subprocess.Popen(
        [sys.executable, "-c", PUBLISHER, str(store), durability],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert proc.stdout is not None
    acked = 0
    deadline = time.monotonic() + delay
    while time.monotonic() < deadline:
        line = proc.stdout.readline()
        if not line:
            break
        acked = int(line)
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait()
    # Lines printed after we stopped reading are also acknowledged.
    for line in proc.stdout.read().split():
        acked = int(line)
    proc.stdout.close()
    assert acked > 0, "publisher made no progress before the kill"

    with batchloom.open(store) as app:
        t = app.topic("t")
        seen: list[int] = []
        for p in range(2):
            offset = 0
            expected_offset = 0
            while True:
                batch = t.poll(p, offset, max_records=1000)
                if not batch:
                    break
                for m in batch:
                    assert m.offset == expected_offset, "offsets must be contiguous"
                    expected_offset += 1
                    assert m.value["i"] % 2 == p
                    seen.append(m.value["i"])
                offset = batch[-1].offset + 1
        # Each partition holds an unbroken prefix of its own records (no gaps, no
        # duplicates, nothing invented), and every acknowledged record is present.
        # A kill can land between the two partitions' writes of one batch, so the
        # partitions may differ in length by up to one batch.
        for p in range(2):
            mine = [i for i in seen if i % 2 == p]
            assert mine == list(range(p, p + 2 * len(mine), 2))
        assert set(range(acked)) <= set(seen)
        # The store is writable after recovery and offsets continue.
        meta = t.publish({"i": -1}, partition=0)
        assert meta.offset == sum(1 for i in seen if i % 2 == 0)


def _active_log(store: Path, partition: int) -> Path:
    return sorted((store / "topics" / "t" / str(partition)).glob("*.log"))[-1]


@pytest.mark.parametrize("damage", ["cut", "garbage"])
def test_torn_tail_after_kill_is_truncated(tmp_path: Path, damage: str) -> None:
    """kill -9 alone cannot tear a record (the kernel finishes the write syscall),
    so simulate what power loss can leave behind: a cut-off or garbage tail."""
    store = tmp_path / "store"
    proc = subprocess.Popen(
        [sys.executable, "-c", PUBLISHER, str(store), "os"], stdout=subprocess.PIPE, text=True
    )
    assert proc.stdout is not None
    for _ in range(10):
        proc.stdout.readline()
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait()
    proc.stdout.close()

    log = _active_log(store, 0)
    size = log.stat().st_size
    with log.open("r+b") as f:
        if damage == "cut":
            f.truncate(size - 37)
        else:
            f.seek(size)
            f.write(b"\xff\x00\x00\x00torn-record-bytes")

    with batchloom.open(store) as app:
        msgs = app.topic("t").poll(0, 0, max_records=100_000)
        values = [m.value["i"] for m in msgs]
        assert values == list(range(0, 2 * len(values), 2))
        assert [m.offset for m in msgs] == list(range(len(msgs)))
        assert _active_log(store, 0).stat().st_size < size + (0 if damage == "cut" else 1)
        meta = app.topic("t").publish({"i": -1}, partition=0)
        assert meta.offset == len(msgs)


SHARED_PUBLISHER = r"""
import sys, batchloom
app = batchloom.open(sys.argv[1])
t = app.topic("t", partitions=1, segment_bytes=16384)
name = sys.argv[2]
i = 0
while True:
    t.publish_many([{"w": name, "i": i + j, "pad": "x" * 100} for j in range(10)])
    i += 10
    sys.stdout.write(f"{i}\n")  # acknowledged
    sys.stdout.flush()
"""


def test_kill9_one_of_two_writers_on_one_partition(tmp_path: Path) -> None:
    """Two processes append to the same partition; one is killed mid-append (D7, D9)."""
    store = tmp_path / "store"
    with batchloom.open(store) as app:
        app.topic("t", partitions=1, segment_bytes=16384)
    procs = {
        name: subprocess.Popen(
            [sys.executable, "-c", SHARED_PUBLISHER, str(store), name],
            stdout=subprocess.PIPE,
            text=True,
        )
        for name in ("victim", "survivor")
    }
    acked: dict[str, int] = {}
    try:
        time.sleep(1.0)
        os.kill(procs["victim"].pid, signal.SIGKILL)
        procs["victim"].wait()
        time.sleep(0.5)  # the survivor keeps writing after the crash
        procs["survivor"].terminate()
        procs["survivor"].wait()
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()
    for name, p in procs.items():
        assert p.stdout is not None
        lines = p.stdout.read().split()
        acked[name] = int(lines[-1]) if lines else 0
    assert acked["victim"] > 0 and acked["survivor"] > 0

    with batchloom.open(store) as app:
        t = app.topic("t")
        msgs = []
        offset = 0
        while batch := t.poll(0, offset, max_records=5000):
            msgs += batch
            offset = batch[-1].offset + 1
    assert [m.offset for m in msgs] == list(range(len(msgs)))  # contiguous, no gaps
    for name, n in acked.items():
        got = sorted(m.value["i"] for m in msgs if m.value["w"] == name)
        # Every acknowledged record is there; at most one unacknowledged batch beyond.
        assert got[:n] == list(range(n)), name
        assert len(got) - n <= 10, name
