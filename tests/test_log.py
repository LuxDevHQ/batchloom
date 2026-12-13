from __future__ import annotations

import datetime as dt
import threading
from pathlib import Path
from typing import Iterator

import pytest

import batchloom
from batchloom import Record
from batchloom.errors import (
    InvalidArgumentError,
    NotAStoreError,
    StoreClosedError,
    TopicNotFoundError,
)


@pytest.fixture
def app(tmp_path: Path) -> Iterator[batchloom.App]:
    a = batchloom.open(tmp_path / "store")
    yield a
    a.close()


def test_publish_and_poll_round_trip(app: batchloom.App) -> None:
    orders = app.topic("orders")
    meta = orders.publish({"id": 1, "total": 42.5, "items": ["a", "b"]})
    assert (meta.topic, meta.partition, meta.offset) == ("orders", 0, 0)
    assert meta.timestamp.tzinfo is not None

    msgs = orders.poll()
    assert len(msgs) == 1
    m = msgs[0]
    assert m.value == {"id": 1, "total": 42.5, "items": ["a", "b"]}
    assert m.offset == 0 and m.key is None and m.headers == {}
    assert m.timestamp_ms == meta.timestamp_ms


@pytest.mark.parametrize(
    "value",
    [b"raw bytes", b"", "text", 7, 3.5, None, True, [1, [2, 3]], {"nested": {"x": b"\x00"}}],
)
def test_value_types_round_trip(app: batchloom.App, value: object) -> None:
    t = app.topic("t")
    t.publish(value)
    assert t.poll()[0].value == value


def test_bytearray_and_memoryview_are_stored_raw(app: batchloom.App) -> None:
    t = app.topic("t")
    t.publish_many([bytearray(b"ab"), memoryview(b"cd")])
    assert [m.value for m in t.poll()] == [b"ab", b"cd"]


def test_aware_datetime_values_round_trip(app: batchloom.App) -> None:
    t = app.topic("t")
    when = dt.datetime(2026, 1, 2, 3, 4, 5, tzinfo=dt.timezone.utc)
    t.publish({"at": when})
    assert t.poll()[0].value == {"at": when}


def test_unserializable_value_is_rejected(app: batchloom.App) -> None:
    with pytest.raises(InvalidArgumentError, match="msgpack"):
        app.topic("t").publish(object())


def test_keys_headers_and_timestamps(app: batchloom.App) -> None:
    t = app.topic("t")
    when = dt.datetime(2025, 6, 1, tzinfo=dt.timezone.utc)
    t.publish(b"v", key="user-1", headers={"trace": "abc", "bin": b"\x01"}, timestamp=when)
    t.publish(b"v", key=b"\xff")
    t.publish(b"v", key="")
    a, b, c = t.poll()
    assert a.key == "user-1" and a.headers == {"trace": "abc", "bin": b"\x01"}
    assert a.timestamp == when
    assert b.key == b"\xff"
    assert c.key == ""


def test_same_key_same_partition(app: batchloom.App) -> None:
    t = app.topic("t", partitions=4)
    parts = {t.publish(i, key="customer-9").partition for i in range(20)}
    assert len(parts) == 1
    spread = {m.partition for m in t.publish_many(range(8))}
    assert spread == {0, 1, 2, 3}


def test_explicit_partition(app: batchloom.App) -> None:
    t = app.topic("t", partitions=3)
    assert t.publish("x", partition=2).partition == 2
    assert t.poll(partition=2)[0].value == "x"
    with pytest.raises(InvalidArgumentError):
        t.publish("x", partition=3)
    with pytest.raises(InvalidArgumentError):
        t.publish("x", partition=-1)


def test_publish_many_mixed_and_ordered(app: batchloom.App) -> None:
    t = app.topic("t")
    metas = t.publish_many([{"n": 0}, Record({"n": 1}, key="k"), b"two"])
    assert [m.offset for m in metas] == [0, 1, 2]
    assert [m.value for m in t.poll()] == [{"n": 0}, {"n": 1}, b"two"]
    assert t.publish_many([]) == []


def test_poll_paging_and_limits(app: batchloom.App) -> None:
    t = app.topic("t")
    t.publish_many(range(1000))
    seen: list[int] = []
    offset = 0
    while True:
        batch = t.poll(offset=offset, max_records=128)
        if not batch:
            break
        seen.extend(m.value for m in batch)
        offset = batch[-1].offset + 1
    assert seen == list(range(1000))
    assert len(t.poll(max_bytes=1)) == 1
    assert t.poll(offset=1000) == []
    with pytest.raises(InvalidArgumentError):
        t.poll(max_records=0)


def test_data_survives_reopen(tmp_path: Path) -> None:
    with batchloom.open(tmp_path / "s") as app:
        app.topic("a", partitions=2).publish_many(Record(i, partition=i % 2) for i in range(10))
        app.topic("b")
    with batchloom.open(tmp_path / "s") as app:
        assert app.topics() == ["a", "b"]
        a = app.topic("a")
        assert a.partitions == 2
        assert [m.value for m in a.poll(0)] == [0, 2, 4, 6, 8]
        assert a.offsets() == [(0, 5), (0, 5)]


def test_topic_settings_are_checked_on_reuse(app: batchloom.App) -> None:
    app.topic("t", partitions=2, retention=dt.timedelta(hours=1))
    assert app.topic("t").partitions == 2
    assert app.topic("t", retention=3600).partitions == 2
    with pytest.raises(InvalidArgumentError, match="partitions"):
        app.topic("t", partitions=3)
    with pytest.raises(InvalidArgumentError, match="retention_ms"):
        app.topic("t", retention="forever")


def test_topic_info(app: batchloom.App) -> None:
    t = app.topic("t", partitions=2, retention="forever", retention_bytes=10_000_000)
    t.publish("x", partition=1)
    info = t.info()
    assert info.name == "t" and info.partitions == 2
    assert info.config["retention_ms"] == -1
    assert info.config["retention_bytes"] == 10_000_000
    assert info.offsets == [(0, 0), (0, 1)]
    assert info.created_at.tzinfo is not None


@pytest.mark.parametrize(
    "kwargs",
    [
        {"partitions": 0},
        {"partitions": True},
        {"retention": "sometimes"},
        {"retention": -5},
        {"retention_bytes": 0},
        {"segment_bytes": 10},
        {"segment_age": "1d"},
    ],
)
def test_bad_topic_settings(app: batchloom.App, kwargs: dict[str, object]) -> None:
    with pytest.raises(InvalidArgumentError):
        app.topic("t", **kwargs)  # type: ignore[arg-type]


@pytest.mark.parametrize("name", ["", "a/b", "..", "x" * 201, "spaces here"])
def test_bad_topic_names(app: batchloom.App, name: str) -> None:
    with pytest.raises(InvalidArgumentError):
        app.topic(name)


def test_bad_arguments(app: batchloom.App) -> None:
    t = app.topic("t")
    with pytest.raises(InvalidArgumentError, match="key"):
        t.publish("x", key=5)  # type: ignore[arg-type]
    with pytest.raises(InvalidArgumentError, match="header"):
        t.publish("x", headers={"h": 1})  # type: ignore[dict-item]
    with pytest.raises(InvalidArgumentError, match="timezone"):
        t.publish("x", timestamp=dt.datetime(2026, 1, 1))
    with pytest.raises(InvalidArgumentError):
        batchloom.open(app.path, durability="sometimes")


def test_retention_by_size(app: batchloom.App) -> None:
    t = app.topic("t", segment_bytes=1024, retention_bytes=4096, retention="forever")
    t.publish_many(b"x" * 100 for _ in range(200))
    assert app.enforce_retention() > 0
    start, end = t.offsets()[0]
    assert start > 0 and end == 200
    assert t.poll(offset=0)[0].offset == start


def test_retention_by_time_runs_on_open(tmp_path: Path) -> None:
    old = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=2)
    with batchloom.open(tmp_path / "s") as app:
        t = app.topic("t", segment_bytes=1024, retention=dt.timedelta(days=1))
        t.publish_many(Record(b"x" * 100, timestamp=old) for _ in range(100))
        t.publish(b"fresh")
    with batchloom.open(tmp_path / "s") as app:
        msgs = app.topic("t").poll()
        assert msgs[0].value == b"x" * 100 or msgs[0].value == b"fresh"
        start, end = app.topic("t").offsets()[0]
        assert end == 101 and start > 0


def test_shared_open_and_close(tmp_path: Path) -> None:
    app = batchloom.open(tmp_path / "s")
    t = app.topic("t")
    with batchloom.open(tmp_path / "s") as other:  # shared mode (D9)
        other.topic("t").publish("from other")
        assert [m.value for m in t.poll()] == ["from other"]
        assert other.topics() == ["t"]
    app.close()
    app.close()  # idempotent
    assert app.closed
    with pytest.raises(StoreClosedError):
        t.publish("x")
    with batchloom.open(tmp_path / "s") as again:  # lock was released
        assert again.topics() == ["t"]


def test_refuses_non_store_directory(tmp_path: Path) -> None:
    (tmp_path / "notes.txt").write_text("mine")
    with pytest.raises(NotAStoreError):
        batchloom.open(tmp_path)


def test_unknown_topic_info(app: batchloom.App) -> None:
    from batchloom._backend import LocalBackend

    assert isinstance(app._backend, LocalBackend)
    with pytest.raises(TopicNotFoundError):
        app._backend.topic_info("nope")


def test_concurrent_publishers_threads(app: batchloom.App) -> None:
    t = app.topic("t")
    errors: list[BaseException] = []

    def worker(n: int) -> None:
        try:
            for i in range(50):
                t.publish({"w": n, "i": i})
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(n,)) for n in range(8)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    assert not errors
    msgs = t.poll(max_records=1000)
    assert [m.offset for m in msgs] == list(range(400))
    for n in range(8):  # per-thread order preserved
        assert [m.value["i"] for m in msgs if m.value["w"] == n] == list(range(50))


def test_repr(app: batchloom.App) -> None:
    assert "open" in repr(app)
    assert repr(app.topic("t", partitions=2)) == "<Topic 't' partitions=2>"
