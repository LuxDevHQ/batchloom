# Batchloom

**Streams and schedules in one import.**

[![PyPI](https://img.shields.io/pypi/v/batchloom?include_prereleases)](https://pypi.org/project/batchloom/)
[![Python](https://img.shields.io/pypi/pyversions/batchloom)](https://pypi.org/project/batchloom/)
[![License](https://img.shields.io/pypi/l/batchloom)](https://github.com/LuxDevHQ/batchloom/blob/main/LICENSE)
[![CI](https://github.com/LuxDevHQ/batchloom/actions/workflows/ci.yml/badge.svg)](https://github.com/LuxDevHQ/batchloom/actions/workflows/ci.yml)

Batchloom is an embedded, durable event log for Python. You get partitioned topics,
keyed ordering, retention and crash-safe writes, all stored in a plain directory on disk.
It has no server, broker or daemon to run.

The storage engine is written in Go and compiled into the wheel, so it is fast. A single
process can write about 400,000 records a second in batches. Your code stays in Python,
and you don't need Go installed.

```python
import batchloom

with batchloom.open("./data") as app:
    greetings = app.topic("greetings")
    greetings.publish({"hello": "world"})

    for msg in greetings.poll():
        print(msg.offset, msg.value)   # 0 {'hello': 'world'}
```

> **Status: alpha (0.1.0a2).** The event log described here works and is tested on Linux,
> macOS and Windows. Consumer groups and the pipeline scheduler are next
> (see [Roadmap](#roadmap)). The on-disk format is versioned, but the Python API can
> still change before 0.1.0.

## Contents

- [Install](#install)
- [Core ideas](#core-ideas)
- [Examples](#examples)
  - [Publish and read](#publish-and-read)
  - [Keys and partitions](#keys-and-partitions)
  - [Batch publishing](#batch-publishing)
  - [A resumable consumer loop](#a-resumable-consumer-loop)
  - [Headers, timestamps and raw bytes](#headers-timestamps-and-raw-bytes)
  - [Retention](#retention)
  - [Durability](#durability)
  - [Inspecting a store](#inspecting-a-store)
  - [Handling errors](#handling-errors)
- [API reference](#api-reference)
- [How it stores data](#how-it-stores-data)
- [Platform support](#platform-support)
- [Roadmap](#roadmap)
- [Contributing](#contributing)
- [License](#license)

## Install

```bash
pip install --pre batchloom
```

`--pre` is needed while Batchloom is in alpha. Check the install:

```console
$ batchloom version
batchloom  0.1.0a2
core       0.1.0a2
python     3.13.1
platform   darwin-arm64
```

## Core ideas

| Term | Meaning |
|---|---|
| **Store** | A directory on disk opened with `batchloom.open(path)`. One process opens it at a time. |
| **Topic** | A named, append-only log, such as `orders` or `clicks`. |
| **Partition** | A topic is split into one or more partitions. Order is guaranteed within a partition. |
| **Offset** | The position of a record in its partition: 0, 1, 2 and so on. It never changes and is never reused. |
| **Key** | Optional. Records with the same key always go to the same partition, so they stay in order. |
| **Retention** | How long, or how many bytes, a topic keeps. Old data is deleted in whole segment files. |

## Examples

### Publish and read

```python
import batchloom

app = batchloom.open("./data")          # created if missing
events = app.topic("events")            # created on first use

meta = events.publish({"type": "signup", "user": "ada"})
print(meta.partition, meta.offset)      # 0 0

events.publish({"type": "login", "user": "ada"})

for msg in events.poll(partition=0, offset=0):
    print(msg.offset, msg.timestamp, msg.value)
# 0 2026-12-12 09:30:01.123000+00:00 {'type': 'signup', 'user': 'ada'}
# 1 2026-12-12 09:30:01.124000+00:00 {'type': 'login', 'user': 'ada'}

app.close()                             # or use `with batchloom.open(...) as app:`
```

Values can be anything msgpack can encode: dicts, lists, strings, numbers, booleans, `None`,
`bytes`, and timezone-aware datetimes. Each one comes back as the same Python type.

### Keys and partitions

Give a topic more partitions to spread load. Give each record a key to keep related records
in order:

```python
orders = app.topic("orders", partitions=4)

for event in ["created", "paid", "shipped"]:
    meta = orders.publish({"order": "A-1001", "event": event}, key="A-1001")
    print(meta.partition, meta.offset)
# 1 0
# 1 1
# 1 2      <- same key, same partition, in order

orders.publish({"note": "no key"})                  # keyless: spread round-robin
orders.publish({"note": "pinned"}, partition=0)     # or choose the partition yourself
```

The partition for a key is a stable hash of the key, so it is the same across restarts,
machines and versions.

### Batch publishing

`publish_many` writes a whole batch in one call and syncs to disk once per partition. It is
much faster than calling `publish` in a loop:

```python
from batchloom import Record

clicks = app.topic("clicks", partitions=8)

# Plain values...
clicks.publish_many({"page": f"/item/{i}"} for i in range(10_000))

# ...or Records, when you need keys, headers, partitions or timestamps.
clicks.publish_many(
    Record({"page": "/cart"}, key=f"user-{uid}") for uid in range(1_000)
)
```

### A resumable consumer loop

`poll` returns up to `max_records` messages starting at an offset. To keep reading, poll
again from the last offset plus one. If you save that position, a restarted process
continues where it stopped:

```python
import json
import pathlib
import time

import batchloom

POSITIONS = pathlib.Path("positions.json")


def handle(msg):
    print(f"p{msg.partition}@{msg.offset}: {msg.value}")


with batchloom.open("./data") as app:
    orders = app.topic("orders")
    pos = json.loads(POSITIONS.read_text()) if POSITIONS.exists() else {}

    while True:
        idle = True
        for p in range(orders.partitions):
            batch = orders.poll(p, pos.get(str(p), 0), max_records=500)
            for msg in batch:
                handle(msg)
            if batch:
                pos[str(p)] = batch[-1].offset + 1
                POSITIONS.write_text(json.dumps(pos))
                idle = False
        if idle:
            time.sleep(0.5)
```

Consumer groups, planned for the next release, will store these positions inside the store
and share partitions between processes automatically.

### Headers, timestamps and raw bytes

```python
from datetime import datetime, timezone

audit = app.topic("audit")

audit.publish(
    b"\x00\x01raw-bytes",                         # bytes are stored as-is, not encoded
    key=b"\xde\xad",                              # keys may be str or bytes
    headers={"source": "billing", "trace": b"\x01\x02"},
    timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc),  # default: now
)

msg = audit.poll()[0]
print(msg.value)       # b'\x00\x01raw-bytes'
print(msg.headers)     # {'source': 'billing', 'trace': b'\x01\x02'}
print(msg.timestamp)   # 2026-01-01 00:00:00+00:00
```

To store JSON, Protobuf or Avro, encode it yourself and publish the bytes.

### Retention

Each topic has its own retention policy, chosen when it is created:

```python
from datetime import timedelta

app.topic("metrics", retention=timedelta(days=1))        # keep about 1 day
app.topic("logs", retention_bytes=500 * 1024 * 1024)     # at most 500 MiB per partition
app.topic("ledger", retention="forever")                 # never delete
app.topic("small", segment_bytes=1024 * 1024,            # roll segment files at 1 MiB
                   segment_age=timedelta(hours=1))       # or every hour
```

The default retention is 7 days. Old data is removed when the store opens, and whenever you
call `app.enforce_retention()`. After that, `poll` from an old offset starts at the first
offset still kept.

A topic's settings are fixed once it exists. Calling `app.topic("metrics")` with no
settings returns the existing topic. Passing settings that differ from the stored ones
raises `InvalidArgumentError`, so a configuration mistake doesn't go unnoticed.

### Durability

```python
batchloom.open("./data")                     # durability="batch" (default)
batchloom.open("./data", durability="os")    # faster
```

| Mode | What happens on `publish` | Survives process crash | Survives power loss |
|---|---|---|---|
| `"batch"` | fsync before returning (`F_FULLFSYNC` on macOS) | Yes | Yes |
| `"os"` | written to the OS page cache | Yes | Recent writes may be lost |

When a store opens after a crash, Batchloom checks the newest data with CRC32C checksums.
It cuts off any half-written record at the end and rebuilds its indexes. Records that were
acknowledged under `"batch"` are never lost.

### Inspecting a store

```python
print(app.topics())                 # ['audit', 'clicks', 'events', 'greetings', 'orders', ...]

info = app.topic("orders").info()
print(info.partitions)              # 4
print(info.created_at)              # 2026-12-12 09:30:01.120000+00:00
print(info.config["retention_ms"])  # 604800000
print(info.offsets)                 # [(0, 2), (0, 3), (0, 0), (0, 0)]  -> (start, end) per partition

start, end = app.topic("orders").offsets()[1]
print(f"partition 1 holds {end - start} records")   # partition 1 holds 3 records
```

### Handling errors

All errors subclass `batchloom.errors.BatchloomError`:

```python
import batchloom
from batchloom.errors import StoreLockedError

app = batchloom.open("./data")
try:
    batchloom.open("./data")          # a second open of the same store
except StoreLockedError as exc:
    print(exc)                        # store ./data is already open in another process or handle
```

| Exception | Raised when |
|---|---|
| `InvalidArgumentError` (also a `ValueError`) | A bad argument, an unserializable value, or changed topic settings |
| `StoreLockedError` | Another `App` or process already has the store open |
| `StoreClosedError` | Using an `App` after `close()` |
| `NotAStoreError` | Opening a non-empty directory that isn't a Batchloom store |
| `IncompatibleStoreError` | Opening a store written by a newer, incompatible format version |
| `CorruptStoreError` | Damaged data that recovery cannot repair |
| `CoreLibraryError` (also an `ImportError`) | The compiled core can't load, for example on Alpine/musl |

## API reference

**`batchloom.open(path, *, durability="batch") -> App`**
Opens or creates a store. Use it as a context manager, or call `close()`.

**`App`**

- `topic(name, *, partitions=None, retention=None, retention_bytes=None, segment_bytes=None, segment_age=None) -> Topic`
  returns a topic and creates it on first use.
- `topics() -> list[str]` returns topic names, sorted.
- `enforce_retention() -> int` deletes expired segments now and returns how many were deleted.
- `close()`, plus the read-only properties `path` and `closed`.

**`Topic`**

- `publish(value, *, key=None, headers=None, partition=None, timestamp=None) -> RecordMetadata`
- `publish_many(records) -> list[RecordMetadata]`, where each item is a plain value or a `Record(...)`
- `poll(partition=0, offset=0, *, max_records=500, max_bytes=8 MiB) -> list[Message]`
- `info() -> TopicInfo`
- `offsets() -> list[tuple[int, int]]`
- The attributes `name` and `partitions`.

**Data classes**

- `Message`: `topic`, `partition`, `offset`, `key`, `value`, `headers`, `timestamp_ms`, `timestamp`
- `RecordMetadata`: `topic`, `partition`, `offset`, `timestamp_ms`, `timestamp`
- `Record`: `value`, `key`, `headers`, `partition`, `timestamp`
- `TopicInfo`: `name`, `partitions`, `created_at`, `config`, `offsets`

The package is fully typed (`py.typed`), and the Go core releases the GIL while it works.

## How it stores data

```
data/
├── BATCHLOOM          # format marker and version
├── LOCK               # held while the store is open
├── meta.db            # topic catalog (SQLite, WAL)
└── topics/
    └── orders/
        ├── 0/
        │   ├── 00000000000000000000.log   # records, each with a CRC32C checksum
        │   └── 00000000000000000000.idx   # sparse offset index
        └── 1/ …
```

Segment files roll over by size or age and are deleted whole by retention. The store is an
ordinary directory: you can back it up with `cp`, `rsync` or a volume snapshot while it is
closed.

## Platform support

| OS | Architectures | Python |
|---|---|---|
| Linux (glibc: Debian, Ubuntu, RHEL, Amazon Linux…) | x86_64, aarch64 | 3.9+ |
| macOS 13+ | Apple silicon, Intel | 3.9+ |
| Windows 10+ | x86_64 | 3.9+ |

Alpine and other musl-based Linux are **not** supported, because the Go runtime can't be
loaded as a shared library on musl. In Docker, use a glibc image such as `python:3.13-slim`.

## Roadmap

| Version | Feature |
|---|---|
| 0.1.0a2 | Durable partitioned log, retention, crash recovery, wheels for 5 platforms (**this release**) |
| next | **Consumer groups**: committed offsets kept in the store, partition sharing across processes, `@topic.consume(group=...)` |
| next | **Pipelines**: `@app.pipeline(schedule="0 * * * *")` cron jobs and event-triggered pipelines, run with `app.run()` |
| later | CLI tools for inspecting topics and groups |

See the [changelog](https://github.com/LuxDevHQ/batchloom/blob/main/CHANGELOG.md) for details.

## Contributing

Bug reports and pull requests are welcome at
[github.com/LuxDevHQ/batchloom](https://github.com/LuxDevHQ/batchloom).
To build from source you need Go 1.26+, a C compiler and [uv](https://docs.astral.sh/uv/).
See [CONTRIBUTING.md](https://github.com/LuxDevHQ/batchloom/blob/main/CONTRIBUTING.md).

## License

Apache-2.0. See [LICENSE](https://github.com/LuxDevHQ/batchloom/blob/main/LICENSE) and
[NOTICE](https://github.com/LuxDevHQ/batchloom/blob/main/NOTICE).
