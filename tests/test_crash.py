"""Crash safety: kill -9 a publisher mid-append, then reopen (D7)."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

import tidestream

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="SIGKILL is POSIX-only")

PUBLISHER = r"""
import sys, tidestream
app = tidestream.open(sys.argv[1], durability=sys.argv[2])
t = app.topic("t", partitions=2, segment_bytes=16384)
i = 0
while True:
    batch = [tidestream.Record({"i": i + j, "pad": "x" * 200}, partition=(i + j) % 2)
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

    with tidestream.open(store) as app:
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

    with tidestream.open(store) as app:
        msgs = app.topic("t").poll(0, 0, max_records=100_000)
        values = [m.value["i"] for m in msgs]
        assert values == list(range(0, 2 * len(values), 2))
        assert [m.offset for m in msgs] == list(range(len(msgs)))
        assert _active_log(store, 0).stat().st_size < size + (0 if damage == "cut" else 1)
        meta = app.topic("t").publish({"i": -1}, partition=0)
        assert meta.offset == len(msgs)
