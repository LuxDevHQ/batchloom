# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.0a3] - 2026-12-13

Consumer groups across processes (M3) and the pipeline scheduler (M4).

### Fixed
- Several processes creating the same new store at once could fail with `NotAStoreError`
  (one saw the other's half-created directory) or `SQLITE_BUSY`. Creating a store now holds
  the LOCK file exclusively and sets up `meta.db` before the marker is written; opening an
  existing store never waits for its users. Tested with concurrent creators, a creator
  that crashed midway, and a marker deleted under a store in use (bounded wait, then
  `StoreLockedError`).
- Windows: a process task whose child process died while importing the main module (for
  example, a script without an `if __name__ == "__main__":` guard) waited forever instead
  of failing with an explanation.

### Breaking
- **A store can be opened more than once.** Opening a store that is already open, by
  another `App` or another process, no longer raises `StoreLockedError`. Stores now open in
  shared mode, so several processes can share topics, consumer groups and pipelines (D9).
  Code that relied on `StoreLockedError` to stop a second copy of a program from
  running needs its own guard. The choice between shared-by-default and an opt-in
  `shared=True` is still open (docs/design/consumer-groups.md) and may change before 0.1.0.
- **Upgraded stores can't be opened by older releases.** Stores opened by this release are
  upgraded to meta schema 3, and 0.1.0a1/a2 then refuse them with `IncompatibleStoreError`.

### Added — M4: scheduler, tasks and pipelines
- `@app.task(retries=, retry_delay=, timeout=, executor="thread"|"process", serializer="msgpack"|"pickle")`
  and `@app.pipeline(schedule=, timezone=, catchup=)`. The pipeline body is traced into a
  task graph; results pass between tasks through the store (inline up to 256 KiB, then
  as files under `results/`).
- Cron schedules (5 fields, names, ranges, steps, `@hourly`-style aliases, `@every <duration>`
  or a `timedelta`) in any IANA timezone, with defined daylight-saving behaviour.
- `app.trigger(name, params=, key=)`, `app.runs()`, `app.run_info()`, `app.result()`,
  `app.pipelines()`, `batchloom.current_run()`.
- `app.run()` and `app.run_once()` now also run the scheduler; `app.run()` enforces
  retention every 5 minutes. New `task_lease` and `tick_interval` arguments.
- `batchloom.open(..., executor="thread", max_workers=4)`.
- Crash safety: task attempts are leased. A killed worker's unfinished tasks are retried
  (if they have retries left), finished ones are never re-run, and each schedule slot gets
  one run even with several scheduler processes.
- New errors: `PipelineNotFoundError`, `RunNotFoundError`, `TaskNotFoundError`, `TaskFailedError`.
- Example `examples/hourly_pipeline.py`, run in CI.

### Changed — storage
- The metadata schema moves to version 3 (adds `pipelines`, `runs` and `task_runs`). Stores
  from 0.1.0a1/a2 (schema 1) are upgraded in place on open; this is tested against a store
  written by the 0.1.0a2 wheel. Batchloom 0.1.0a2 refuses an upgraded store with
  `IncompatibleStoreError`. Log segments are unchanged.

### Added — M3: consumer groups and multi-process stores
- Any number of processes can open the same store at once. Each partition serializes
  writers with its own file lock, and every process picks up appends, segment rolls and
  retention deletes made by the others.
- Consumer groups: `topic.consumer(group, session_timeout=, start="earliest"|"latest")`
  returns a `Consumer` with `poll()`, `commit()`, `assignment`, `pending`, `close()`.
  Members heartbeat from a background thread; a member that stops is evicted after
  `session_timeout`.
- Deterministic sticky assignment. A partition moves to its new member only after the
  old one finishes its batch and releases it, or is evicted, so no partition has two
  live owners. A commit by a non-owner raises `StaleGenerationError`.
- `@topic.consume(group=, batch_size=)` handlers, run by `app.run()` (until `stop()`,
  Ctrl-C or SIGTERM) or `app.run_once()` (drain what is available, then return).
  Offsets are committed after the handler returns (at-least-once).
- `topic.group_info(group)` (members, committed offsets, lag) and `app.groups()`.
- New errors: `GroupNotFoundError`; `StaleGenerationError` is now raised.

### Changed
- The metadata schema moves to version 2 (adds group tables). Stores are upgraded
  automatically on open; older Batchloom versions refuse an upgraded store.

### Tests
- Fault tests for shared stores: one of two writers on the same partition is killed with
  SIGKILL mid-append, and no acknowledged record is lost; a torn tail left by a dead
  writer is ignored by readers and repaired by the next writer (Go and Python).
- Pipelines: kill -9 of a worker mid-task (the task is retried after its lease expires),
  and two schedulers on one store creating each slot exactly once.

## [0.1.0a2] - 2026-12-12

Documentation release: no code changes.

### Changed
- The README, which is also the PyPI project page, now documents the API that ships in
  this release, with tested examples. Consumer groups and pipelines are listed under the
  roadmap as planned, not as working.
- Added a Documentation link to the package metadata.

## [0.1.0a1] - 2026-12-11

First pre-release: the Go core, packaging, and the log store (milestones M1 and M2).
Consumer groups, the scheduler, pipelines and the full CLI come in later releases.

### Added — M2: log store
- `batchloom.open(path, durability="batch"|"os")` returns an `App`; one process may hold a
  store at a time (`StoreLockedError` otherwise; shared multi-process mode comes in M3).
- `app.topic(name, partitions=, retention=, retention_bytes=, segment_bytes=, segment_age=)`
  gets or creates a topic; changing settings of an existing topic is refused.
- `topic.publish(value, key=, headers=, partition=, timestamp=)` and
  `topic.publish_many([...])`. `bytes` are stored raw; other values use msgpack.
  Same key → same partition (FNV-1a); keyless records go round-robin.
- `topic.poll(partition, offset, max_records=, max_bytes=)` returns `Message` objects;
  `topic.info()` / `topic.offsets()`; `app.topics()`; `app.enforce_retention()`.
- Storage format v1: append-only segments with CRC32C per record, sparse offset
  index, size- and age-based segment roll, time- and size-based retention (also
  applied on open). Topic configs live in SQLite (`meta.db`, WAL, `synchronous=FULL`).
- Crash recovery: on open the active segment is re-verified and any torn tail is
  truncated; a missing or damaged index is rebuilt.
- `durability="batch"` fsyncs every publish call (`F_FULLFSYNC` on macOS).
- New exceptions: `InvalidArgumentError`, `TopicNotFoundError`, `TopicExistsError`,
  `StoreLockedError`, `StoreClosedError`, `NotAStoreError`, `CorruptStoreError`.

### Changed
- Building from source now needs Go 1.26+ (required by `modernc.org/sqlite`).

### Added — M1: scaffold
- M1 scaffold: Go core built as a C shared library (`go build -buildmode=c-shared`)
  exporting `Version`, `LastError` and `FreeBuffer`.
- Hatch build hook that compiles the core and tags the wheel `py3-none-<platform>`.
- ctypes bindings (`batchloom._bindings`) with every export's signature declared in one
  place, and a test that checks them against the Go `//export` list.
- Error contract: fallible core calls return a negative code; `LastError(code)` returns
  that call's message, so concurrent threads never read each other's errors.
- `batchloom.errors` exception hierarchy rooted at `BatchloomError`.
- `batchloom.__version__`, single-sourced from the git tag via hatch-vcs and compiled
  into the core.
- `batchloom version [--json]` CLI and `python -m batchloom`.
- Wheels target macOS 13+ (the minimum current Go supports; DECISIONS.md D14).
- Clear `CoreLibraryError` on Alpine/musl, where Go shared libraries cannot be loaded yet (D15).
- CI on Linux, macOS and Windows: ruff, mypy, pytest, `go vet`, `go test -race`, and
  a wheel build plus fresh-venv smoke test.
