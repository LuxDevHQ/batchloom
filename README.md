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

> **Status: alpha (0.1.0a3).** The event log, consumer groups and the pipeline scheduler
> work and are tested on Linux, macOS and Windows. Event-triggered pipelines, backfills
> and a CLI are next (see [Roadmap](#roadmap)). The on-disk format is versioned and older
> stores are upgraded on open, but the Python API can still change before 0.1.0.

## Contents

- [Install](#install)
- [Core ideas](#core-ideas)
- [Examples](#examples)
  - [Publish and read](#publish-and-read)
  - [Keys and partitions](#keys-and-partitions)
  - [Batch publishing](#batch-publishing)
  - [Consumer groups](#consumer-groups)
  - [Headers, timestamps and raw bytes](#headers-timestamps-and-raw-bytes)
  - [Retention](#retention)
  - [Durability](#durability)
  - [Inspecting a store](#inspecting-a-store)
  - [Handling errors](#handling-errors)
- [Pipelines and scheduled tasks](#pipelines-and-scheduled-tasks)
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

### Consumer groups

A consumer group reads a topic once between all its members. Each partition belongs to
one member at a time, and the group stores how far it has read (its committed offsets)
in the store, so a restarted program continues where the group stopped.

```python
import batchloom

app = batchloom.open("./data")
orders = app.topic("orders", partitions=4)


@orders.consume(group="billing", batch_size=100)
def bill(batch):
    for msg in batch:
        print(f"billing order {msg.value} from partition {msg.partition}")


if __name__ == "__main__":
    app.run()      # until Ctrl-C / SIGTERM; or app.run_once() to drain and return
```

- **Several processes.** Start the same program three times and the three processes
  split the four partitions between them. Any number of processes can open one store at
  the same time (local disks only; not NFS or SMB).
- **Failover.** If a process stops or dies, its partitions move to the others. A clean
  stop hands them over at once; a crashed process's partitions move once it misses
  heartbeats for `session_timeout` (10 s by default).
- **Handover between batches.** A partition changes owner only between batches, so two
  live members never process the same partition at the same time.
- **At-least-once delivery.** Offsets are committed after the handler returns. A batch
  whose handler raises, or whose process dies before the commit, is delivered again, so
  make handlers idempotent. If a handler raises, `app.run()` stops and re-raises the
  exception.
- **Starting position.** `start="earliest"` (the default) reads a new group from the
  oldest retained message; `start="latest"` only reads messages published after the group
  first starts.

For full control, use a `Consumer` directly:

```python
with orders.consumer("audit") as consumer:
    batch = consumer.poll(500, timeout=1.0)   # messages from this member's partitions
    for msg in batch:
        ...
    consumer.commit()                          # record that these are done

info = orders.group_info("audit")
print(info.members, info.committed, info.lag)
```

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
from batchloom.errors import InvalidArgumentError

app = batchloom.open("./data")
app.topic("sensors", partitions=2)
try:
    app.topic("sensors", partitions=4)   # settings differ from the existing topic
except InvalidArgumentError as exc:
    print(exc)                           # topic "sensors" exists with 2 partitions; changing ...
```

| Exception | Raised when |
|---|---|
| `InvalidArgumentError` (also a `ValueError`) | A bad argument, an unserializable value, or changed topic settings |
| `StaleGenerationError` | `Consumer.commit()` for partitions this member no longer owns (nothing is committed) |
| `GroupNotFoundError` (also a `LookupError`) | `group_info()` for a group that never existed |
| `StoreLockedError` | Reserved for future exclusive maintenance; opening a store twice is allowed since 0.1.0a3 |
| `StoreClosedError` | Using an `App` after `close()` |
| `NotAStoreError` | Opening a non-empty directory that isn't a Batchloom store |
| `IncompatibleStoreError` | Opening a store written by a newer, incompatible format version |
| `CorruptStoreError` | Damaged data that recovery cannot repair |
| `CoreLibraryError` (also an `ImportError`) | The compiled core can't load, for example on Alpine/musl |

## Pipelines and scheduled tasks

A **task** is a Python function with retry and timeout rules. A **pipeline** strings
tasks together; Batchloom runs it on a cron schedule or when you trigger it, passes
results between the tasks through the store, and remembers which tasks finished, so a
crash never repeats completed work.

```python
import batchloom

app = batchloom.open("./data")


@app.task(retries=3, retry_delay=10, timeout=300)
def extract():
    return [{"amount": 120.0}, {"amount": 80.5}]


@app.task
def transform(rows, min_amount):
    return [r["amount"] for r in rows if r["amount"] >= min_amount]


@app.task
def load(amounts):
    return {"count": len(amounts), "total": sum(amounts)}


@app.pipeline(schedule="0 * * * *", timezone="Africa/Nairobi")
def hourly_sales():
    load(transform(extract(), min_amount=0))


if __name__ == "__main__":
    app.run()          # runs hourly_sales at the top of every hour until Ctrl-C
```

How it works:

- **The pipeline body is traced, not run.** When `@app.pipeline` is applied, Batchloom
  calls the body once with placeholders, which records the graph
  `extract → transform → load`. The body may only call tasks and pass their results
  (and constants such as `min_amount=0`) to other tasks. Indexing a result or branching
  on it raises an error at that point, because the value does not exist yet.
- **Outside a pipeline, a task is a plain function.** `transform([...], min_amount=1)` just
  runs, which keeps tasks easy to unit-test.
- **Results pass through the store.** They are stored with msgpack: dicts, lists, strings,
  numbers, bytes and timezone-aware datetimes. For other objects, declare
  `@app.task(serializer="pickle")`. Unpickling can run code, so use pickle only for data
  your own tasks produce.
- **Each task gets a run context.** `batchloom.current_run()` inside a task gives the
  pipeline name, run id, attempt number, `logical_time` (the schedule slot being run)
  and any `params`.

Running pipelines:

| Call | What it does |
|---|---|
| `app.run()` | Runs schedules, triggered runs and consumer handlers until `app.stop()`, Ctrl-C or SIGTERM. |
| `app.run_once()` | Starts runs for slots that came due, finishes every unfinished run, then returns. Good for cron jobs and tests. |
| `app.trigger("hourly_sales", params={...}, key=None)` | Starts a run now and returns its id. With `key`, repeating the call returns the same run. |
| `hourly_sales()` | Runs the body directly in this thread, with every task inline. For tests. |

Inspecting runs:

```python
run_id = app.trigger("hourly_sales")
app.run_once()

info = app.run_info(run_id)
print(info.status)                               # success
print([(t.task, t.status, t.attempt) for t in info.tasks])
# [('extract', 'success', 1), ('transform', 'success', 1), ('load', 'success', 1)]
print(app.result(run_id, "load"))                # {'count': 2, 'total': 200.5}
print(app.runs("hourly_sales", status="failed")) # []
```

**Schedules** are 5-field cron strings (`"*/15 * * * *"`, `"0 9 * * mon-fri"`), the
aliases `@hourly`, `@daily`, `@weekly`, `@monthly` and `@yearly`, `"@every 30s"`, or a
`timedelta`.

- **Timezones.** Times are wall-clock times in `timezone`. A time skipped by a daylight-saving
  change does not run that day, and a repeated hour runs once.
- **Missed slots.** If nothing was running when slots came due, only the latest missed slot
  runs. Pass `catchup=True` to run every missed slot.

**Retries and timeouts.**

- A failed attempt is retried `retries` times, waiting `retry_delay` seconds between
  attempts. When the last attempt fails, the task is `failed` and the tasks after it are
  `skipped`.
- With `executor="thread"` (the default), a timed-out attempt cannot be stopped, because
  Python cannot kill a thread. It is marked failed, and whatever it returns later is
  discarded.
- With `executor="process"` (per task, or `batchloom.open(..., executor="process")`), every
  attempt runs in a fresh process that is terminated on timeout. Programs using process
  tasks must start the app under `if __name__ == "__main__":`.

**Crashes and several processes.**

- **Each task is claimed by one process.** It holds the task under a lease that it renews
  every second.
- **A killed process loses its unfinished tasks.** If the process dies (even with
  `kill -9`), its lease expires after `task_lease` seconds (default 30). The attempt
  counts as failed and is retried by any process that has the pipeline, if it has
  retries left. Tasks that already finished are not run again.
- **Each scheduled slot runs once.** Every slot gets exactly one run, however many
  processes are running the scheduler.
- **The same code everywhere.** Every process that runs the scheduler should run the same
  pipeline code: the last process to start up registers its definitions, and new runs
  use those.
- **At-least-once.** A task that finished but whose process died before recording the
  result runs again, so make tasks with side effects idempotent.

Finished runs and their results are kept for 30 days.

## API reference

**`batchloom.open(path, *, durability="batch", executor="thread", max_workers=4) -> App`**
Opens or creates a store. Use it as a context manager, or call `close()`. `executor` and
`max_workers` set how and how many tasks this process runs at once.

**`App`**

- `topic(name, *, partitions=None, retention=None, retention_bytes=None, segment_bytes=None, segment_age=None) -> Topic`
  returns a topic and creates it on first use.
- `topics() -> list[str]` returns topic names, sorted.
- `enforce_retention() -> int` deletes expired segments now and returns how many were deleted.
- `close()`, plus the read-only properties `path` and `closed`.
- `task(fn=None, *, name=None, retries=0, retry_delay=1.0, timeout=None, executor=None, serializer="msgpack")`
  is a decorator that returns a `Task`.
- `pipeline(fn=None, *, name=None, schedule=None, timezone="UTC", catchup=False)` is a decorator
  that returns a `Pipeline`, with `.tasks`, `.trigger(params=, key=)` and direct calls.
- `trigger(pipeline, *, params=None, key=None) -> int`
- `run_info(run_id) -> RunInfo`, `runs(pipeline=None, *, status=None, limit=20) -> list[RunInfo]`
- `result(run_id, task) -> Any`, which raises `TaskFailedError` for failed or skipped tasks.
- `pipelines() -> list[PipelineInfo]`
- `run(*, timeout=None, task_lease=30.0, tick_interval=1.0)`, `run_once(...)`, `stop()`
- `groups() -> list[tuple[str, str]]` returns `(group, topic)` for every consumer group.

**`batchloom.current_run() -> RunContext`** inside a task gives `pipeline`, `run_id`, `task`,
`attempt`, `kind`, `logical_time` and `params`.

**`Topic`**

- `publish(value, *, key=None, headers=None, partition=None, timestamp=None) -> RecordMetadata`
- `publish_many(records) -> list[RecordMetadata]`, where each item is a plain value or a `Record(...)`
- `poll(partition=0, offset=0, *, max_records=500, max_bytes=8 MiB) -> list[Message]`
- `info() -> TopicInfo`
- `offsets() -> list[tuple[int, int]]`
- `consumer(group, *, session_timeout=10.0, start="earliest", heartbeat_interval=None) -> Consumer`
- `consume(group, *, batch_size=100, session_timeout=10.0, start="earliest", max_wait=1.0)` is a decorator
  that registers a handler run by `App.run()` and `App.run_once()`.
- `group_info(group) -> GroupInfo`
- The attributes `name` and `partitions`.

**`Consumer`**: `poll(max_records=500, *, timeout=0.0)`, `commit()`, `close()`, `committed()`,
`caught_up()`, `position(partition)`, and the read-only `assignment`, `pending`,
`generation`, `member_id` and `closed`.

**Data classes**

- `Message`: `topic`, `partition`, `offset`, `key`, `value`, `headers`, `timestamp_ms`, `timestamp`
- `RecordMetadata`: `topic`, `partition`, `offset`, `timestamp_ms`, `timestamp`
- `Record`: `value`, `key`, `headers`, `partition`, `timestamp`
- `TopicInfo`: `name`, `partitions`, `created_at`, `config`, `offsets`
- `RunInfo`: `id`, `pipeline`, `kind`, `status`, `logical_time`, `created_at`, `finished_at`,
  `params`, `tasks` (a list of `TaskRunInfo`), `done`
- `TaskRunInfo`: `task`, `function`, `status`, `attempt`, `started_at`, `finished_at`, `error`
- `GroupInfo`: `group`, `topic`, `generation`, `created_at`, `members` (a list of `GroupMemberInfo`:
  `id`, `joined_at`, `last_heartbeat`, `session_timeout`, `owned`, `assigned`), `committed`,
  `lag`, `total_lag`
- `PipelineInfo`: `name`, `schedule`, `timezone`, `catchup`, `tasks`, `next_run`, `updated_at`

Scheduler errors: `PipelineNotFoundError`, `RunNotFoundError`, `TaskNotFoundError`, and
`TaskFailedError` (its `.error` holds the last attempt's traceback).

The package is fully typed (`py.typed`), and the Go core releases the GIL while it works.

## How it stores data

```
data/
├── BATCHLOOM          # format marker and version
├── LOCK               # held (shared) while the store is open
├── meta.db            # topics, groups, pipelines and runs (SQLite, WAL)
├── results/           # task results larger than 256 KiB
└── topics/
    └── orders/
        ├── 0/
        │   ├── LOCK                       # serializes writers across processes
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
| 0.1.0a2 | Durable partitioned log, retention, crash recovery, wheels for 5 platforms |
| 0.1.0a3 | **Consumer groups** across processes and **pipelines** with cron schedules, retries, timeouts and crash recovery (**this release**) |
| next | Event-triggered pipelines (`@app.pipeline(trigger=topic)`) and backfills |
| later | CLI tools for inspecting topics, groups and runs |

See the [changelog](https://github.com/LuxDevHQ/batchloom/blob/main/CHANGELOG.md) for details.

## Contributing

Bug reports and pull requests are welcome at
[github.com/LuxDevHQ/batchloom](https://github.com/LuxDevHQ/batchloom).
To build from source you need Go 1.26+, a C compiler and [uv](https://docs.astral.sh/uv/).
See [CONTRIBUTING.md](https://github.com/LuxDevHQ/batchloom/blob/main/CONTRIBUTING.md).

## License

Apache-2.0. See [LICENSE](https://github.com/LuxDevHQ/batchloom/blob/main/LICENSE) and
[NOTICE](https://github.com/LuxDevHQ/batchloom/blob/main/NOTICE).
