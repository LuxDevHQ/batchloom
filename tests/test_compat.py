"""Stores written by earlier releases open with this one (working rule 2).

``fixtures/store-0.1.0a2`` was written by the 0.1.0a2 wheel from PyPI: topic
``orders`` (3 partitions, 4 KiB segments, 300 keyed records ``{"id", "total"}``)
and topic ``raw`` (one bytes record with a header), both kept forever.
"""

from __future__ import annotations

import os
import shutil
import sqlite3
import subprocess
from pathlib import Path

import pytest

import batchloom
from batchloom.errors import IncompatibleStoreError

FIXTURE = Path(__file__).parent / "fixtures" / "store-0.1.0a2"


@pytest.fixture
def old_store(tmp_path: Path) -> Path:
    dst = tmp_path / "store"
    shutil.copytree(FIXTURE, dst)
    return dst


def schema_version(store: Path) -> int:
    con = sqlite3.connect(store / "meta.db")
    try:
        return int(con.execute("PRAGMA user_version").fetchone()[0])
    finally:
        con.close()


def test_fixture_is_schema_v1() -> None:
    assert schema_version(FIXTURE) == 1


def test_open_0_1_0a2_store_reads_everything_and_upgrades(old_store: Path) -> None:
    with batchloom.open(old_store) as app:
        assert app.topics() == ["orders", "raw"]
        orders = app.topic("orders")
        assert orders.partitions == 3
        values = []
        for p in range(3):
            values += [m.value for m in orders.poll(p, max_records=1000)]
        assert sorted(v["id"] for v in values) == list(range(300))
        assert all(v["total"] == v["id"] * 1.5 for v in values)
        (raw,) = app.topic("raw").poll()
        assert raw.value == b"\x00\x01" and raw.headers == {"h": "v"}
        # New features work on the upgraded store.
        orders.publish({"id": 300}, key="c0")
        with orders.consumer("g") as c:
            assert len(c.poll(1000)) >= 1

        @app.task
        def t() -> int:
            return 1

        @app.pipeline
        def p() -> None:
            t()

        rid = app.trigger("p")
        app.run_once(tick_interval=0.05, task_lease=1.0)
        assert app.result(rid, "t") == 1
    assert schema_version(old_store) == 3


OLD_PYTHON = os.environ.get("BATCHLOOM_OLD_PYTHON")


@pytest.mark.skipif(not OLD_PYTHON, reason="set BATCHLOOM_OLD_PYTHON to a Python with 0.1.0a2")
def test_0_1_0a2_refuses_upgraded_store(old_store: Path) -> None:
    batchloom.open(old_store).close()  # upgrade to schema 3
    code = (
        "import sys, batchloom\n"
        "try:\n"
        "    batchloom.open(sys.argv[1])\n"
        "except batchloom.errors.IncompatibleStoreError as e:\n"
        "    print('refused:', e)\n"
    )
    out = subprocess.run(
        [str(OLD_PYTHON), "-c", code, str(old_store)], capture_output=True, text=True, timeout=60
    )
    assert out.stdout.startswith("refused:"), out.stdout + out.stderr


def test_newer_schema_is_refused(old_store: Path) -> None:
    batchloom.open(old_store).close()
    con = sqlite3.connect(old_store / "meta.db")
    con.execute("PRAGMA user_version = 99")
    con.commit()
    con.close()
    with pytest.raises(IncompatibleStoreError):
        batchloom.open(old_store)
