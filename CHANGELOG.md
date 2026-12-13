# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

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
- Opening a store that is already open no longer raises `StoreLockedError`.
- The metadata schema moves to version 2 (adds group tables). Stores are upgraded
  automatically on open; older Batchloom versions refuse an upgraded store.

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
