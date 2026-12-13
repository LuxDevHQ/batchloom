# Batchloom — Technical Decisions

Each entry has a status: **Proposed** (awaiting approval), **Accepted**, or **Superseded by Dn**.
Changes to the target Python API shape are also recorded here.

---

## D1 — Go core as one c-shared library; Python drives, Go decides
**Status:** Proposed (fixed by the brief)
One `_core.{so,dylib,dll}` per wheel, built with `go build -buildmode=c-shared`. Go owns storage, offsets,
scheduling state and correctness. Python owns the event loop and runs user code. Go never calls into Python,
which means no callbacks, no cgo handles to Python objects, and no Go-to-Python thread hops.

## D2 — Bindings: ctypes (not cffi)
**Status:** Proposed
- ctypes ships with CPython, so the package needs no build-time compiler and has one fewer runtime dependency.
- `ctypes.CDLL` **releases the GIL** for the duration of every foreign call, which is what the brief requires.
- No CPython C-API usage means the wheel is **`py3-none-<platform>`**: **one wheel per platform, not one per Python version.** That is 5 wheels for v0.1 instead of about 30, the test matrix shrinks to match, and Python 3.9–3.14 are covered by the same artifact.
- cffi's ABI mode would give the same result with an extra dependency. Its API mode would force per-version builds. Neither gains anything here.
- Trade-off: ctypes signatures are declared by hand. Mitigation: one `_bindings.py` module with every `argtypes`/`restype` declared, plus a test that checks the export list against `nm`/`dumpbin` output.

## D3 — Minimal dependencies
**Status:** Proposed
- **Go:** standard library, `modernc.org/sqlite` and its dependencies (D5), plus `github.com/vmihailenco/msgpack/v5` (BSD-2-Clause) and its `tagparser` dependency (BSD-2-Clause). No `golang.org/x/*`: file locking uses `syscall` (`flock` on Unix, `LockFileEx` via `syscall.NewLazyDLL` on Windows). Cron parsing is our own code.
- **Python runtime:** `msgpack` (Apache-2.0) only. The CLI uses stdlib `argparse`.
- **Dev only:** pytest, pytest-cov, mypy, ruff, hatchling, hatch-vcs, cibuildwheel, mkdocs-material, mkdocstrings, pip-licenses (all MIT, BSD or Apache-2.0; checked again when `THIRD_PARTY_LICENSES` is generated).
- Anything outside MIT/BSD/Apache-2.0/ISC is raised with you before it is added.
- This set is also what my build sessions can download (see PLAN.md pre-flight).

## D4 — Boundary format: msgpack (not Arrow C Data Interface)
**Status:** Proposed
- Messages are schemaless, row-shaped records (dicts, bytes, strings). msgpack encodes them directly, and Arrow would force a schema per topic.
- Arrow needs `pyarrow` (a large runtime dependency) or a hand-written C Data Interface producer. msgpack is about 100 KB.
- One batch is one call: Python packs `[headers..., payloads...]` into one buffer, Go returns one C-allocated buffer per poll, and Python copies it out and calls `FreeBuffer`. No Go pointers are retained by Python, in line with the cgo pointer rules.
- Payloads are stored as **opaque bytes** in the log. msgpack is the default serializer for `publish(dict)`, and `publish(bytes)` passes through raw. A later columnar export (Arrow/Parquet) can be layered on top without changing the storage format.

## D5 — Metadata store: SQLite via the pure-Go driver
**Status:** Accepted (11 Dec 2026). **Blocked** until Go module downloads are allowed (see PLAN.md, open item O5).
Metadata covers topic configs, consumer-group membership and offsets, pipeline registrations, runs, task states and small task results.
- `modernc.org/sqlite` (BSD-3-Clause): SQLite transpiled to Go, so there is still no cgo SQLite and no C toolchain dependency beyond what `-buildmode=c-shared` already needs.
- One database file, `<store>/meta.db`, in WAL journal mode with `synchronous=FULL`. Every metadata commit point is a SQLite transaction.
- Multi-process access goes through SQLite's own locking, with `busy_timeout` set. Log segments keep their own file locks (D9).
- Schema migrations are versioned (`PRAGMA user_version`) and tied to the store format version (D6).
- Trade-offs accepted: a larger shared library (roughly +8–10 MB per wheel) and slower Go builds.
- The driver pulls in `golang.org/x/sys` (BSD-3) and a few small GitHub-hosted modules (MIT/BSD). That relaxes D3's "no `golang.org/x/*`" for this dependency chain only. All of these are recorded in `THIRD_PARTY_LICENSES`.
- The storage layer stays behind a Go interface (D13), so the backend can still be swapped later.

## D6 — Storage layout and format versioning
**Status:** Proposed
```
<store>/
  BATCHLOOM            # magic + format version (v1) + created_at
  LOCK               # store-wide lock (open/upgrade/compaction)
  meta.db            # SQLite metadata (D5)
  topics/<name>/<partition>/<base_offset>.log  .idx
  results/           # task outputs too large for metadata (D10)
```
- Log record = length, CRC32C, offset, timestamp, key length, key, headers, payload.
- `.idx` is a sparse offset-to-file-position index, rebuildable from the `.log` file.
- **Upgrade policy:** a reader opens any format version it knows. A newer on-disk version causes a refusal with `batchloom.errors.IncompatibleStoreError`. Upgrades are explicit (`batchloom upgrade <dir>`), never silent.

## D7 — Crash safety
**Status:** Proposed
- fsync points: after each `LogAppend` batch (configurable `durability="batch" | "os"`), and on every metadata transaction (SQLite `synchronous=FULL`).
- On macOS, `F_FULLFSYNC` is used, because plain `fsync` there does not flush the drive cache.
- Recovery on open: scan the tail of each active segment, truncate after the last valid CRC, and rebuild the index if it is behind. SQLite performs its own journal recovery on open.

## D8 — Delivery semantics
**Status:** Proposed
At-least-once. Offsets are committed after the handler returns successfully, so a crash between processing and commit redelivers. Handlers should be idempotent, and the docs will say so prominently.

## D9 — Multi-process consumer groups without a server
**Status:** Accepted (13 Dec 2026, built in M3)
- Every process opens the store in shared mode (shared lock on `LOCK`). Each partition
  has its own `LOCK` file: appends, rolls, retention and recovery take it exclusively.
  Before using a partition, a process refreshes its in-memory view: it scans records
  appended past its known end (CRC-checked, so a write in progress is never read), opens
  segments rolled by others, and drops segments deleted by others. Only the lock holder
  truncates a torn tail.
- Group state lives in `meta.db` (schema v2) and every change is one immediate SQLite
  transaction. Members register, heartbeat on an interval (default a third of
  `session_timeout`) and are evicted after `session_timeout`.
- Each partition has a *target* (from the assignment) and an *owner* (allowed to process
  it now). Assignment is sticky and deterministic over sorted member IDs and bumps the
  generation on every membership change. A partition passes to its target only once the
  owner releases it between batches (on its next poll) or is evicted. So no two live
  members own a partition at once, and a commit from a non-owner is refused with
  `StaleGenerationError`.
- The generation is kept for observability; ownership, not the generation number, is what
  commits are checked against.
- Windows cannot delete a file another process has open, so there retention may postpone
  deleting a segment until the other processes have closed it.
- Local filesystems only. NFS and SMB are documented as unsupported.

## D10 — Pipelines are traced into a task graph
**Status:** Accepted (13 Dec 2026, built in M4; see docs/design/scheduler.md)
- Inside a `@app.pipeline` body, calling a `@app.task` function **does not run it**. It returns a lightweight placeholder that records the call and its dependencies. `load(transform(extract()))` therefore builds `extract → transform → load` when the pipeline is registered.
- Outside a pipeline, calling a task runs it directly, which makes tasks easy to unit-test.
- Task results are passed downstream through the result store: msgpack by default, with **opt-in** `serializer="pickle"` per task. The opt-in exists because pickle executes code on load. Small results are kept in `meta.db` and large ones under `results/`.
- Naming stays generic: `task`, `pipeline`, `run`, `task run`, `result`. None of the names in the brief's "do not mirror" list are used.

## D11 — Execution
**Status:** Accepted (13 Dec 2026, built in M4). A worker killed mid-task costs that task one attempt; tasks with `retries=0` then fail rather than being re-run silently.
- `batchloom.open(dir, executor="thread" | "process", max_workers=N)`, overridable per task (`@app.task(executor="process")`).
- **Timeouts:** process tasks are terminated when they time out. Thread tasks are marked `timed_out` and their eventual result is ignored, because Python cannot safely kill a thread. This is documented in the API reference and the FAQ.

## D12 — Packaging: wheels only for v0.1
**Status:** Proposed (fixed by the brief)
No sdist is published, so users never need Go. Building from source (`git clone` with Go 1.26+ and `pip install .`) is documented in CONTRIBUTING.md. Version comes from the git tag via `hatch-vcs`, and `batchloom.__version__` reads it from package metadata, so there is one source of truth.

## D13 — Future server mode
**Status:** Proposed
`batchloom.open(path)` and a future `batchloom.connect(url)` both return an `App` backed by a `Backend` protocol, `_LocalBackend` (ctypes to Go) in v0.1. All public classes talk only to `Backend`, so a network backend can be added without changing the public API.

## D14 — macOS minimum is 13.0; export check parses `//export`
**Status:** Proposed (found during M1, 11 Dec 2026)
- Current Go (1.27) links its runtime for macOS 13, so a wheel tagged `macosx_11_0` would claim support it does not have. `hatch_build.py` defaults `MACOSX_DEPLOYMENT_TARGET` to 13.0 and the wheel is tagged `macosx_13_0_<arch>`. Supporting macOS 11–12 would mean building releases with an old, unsupported Go, which is not worth it.
- CI builds with current stable Go. One job runs the Go tests on the oldest Go that `go.mod` allows (1.26, set by `modernc.org/sqlite` v1.64; raised from 1.22 in M2) to keep that line honest. This only affects building from source; wheel users never need Go.
- D2's export check is done by parsing the `//export` lines in `core/*.go` and resolving each name through ctypes, not by reading `nm`/`dumpbin` output. It works the same on every OS and still works on a stripped (`-s -w`) library.
- `LastError` takes the negative code returned by the failed call, not "the last error of this thread": Go has no thread-local storage, and ctypes calls from different Python threads run on arbitrary OS threads.

## D15 — No musl (Alpine) wheels in v0.1
**Status:** Proposed (tested 11 Dec 2026)
- Tested in `python:3.13-alpine` on arm64 and x86_64 with Go 1.27.5. The core builds, and the Go tests pass, but `ctypes.CDLL` refuses the library: `initial-exec TLS resolves to dynamic definition`.
- Cause: the Go linker gives c-shared libraries initial-exec TLS accesses. glibc tolerates that in a library loaded with dlopen, and musl does not. Go has no flag to change the TLS model. Tracked upstream as golang/go#54805, with the fix proposed in golang/go#71953 (general-dynamic TLS, arm64 first).
- Consequence: `pip install batchloom` on Alpine fails with "no matching distribution". Alpine users should use a glibc-based image (for example `python:3.x-slim`). On musl, the loader error is rewritten into a `CoreLibraryError` that says this.
- Revisit when a Go release supports general-dynamic TLS. Adding `musllinux_1_2` x86_64/aarch64 targets to `release.yml` is then a small change. The commands to re-test are in the M1 notes: build and run pytest in `python:3.13-alpine`.

## D16 — Project renamed from Tidelog to Batchloom
**Status:** Accepted (11 Dec 2026)
- `tidelog` was registered on PyPI on 11 Dec 2026, 13:36 UTC, by an unrelated project (change data capture from PostgreSQL to DuckDB). PyPI names are first come, first served, and PEP 541 does not cover an active project.
- Everything is renamed so the names match: the PyPI distribution, `import batchloom`, the `batchloom` CLI, the GitHub repo `LuxDevHQ/batchloom`, the Go module path, the `BATCHLOOM_*` environment variables and the store marker file (`BATCHLOOM`, header `batchloom-store`). Keeping `import tidelog` under another distribution name was rejected, because it would clash with the other project's import name if both were installed.
- On the same day the project was briefly called Tidestream, then renamed to Batchloom at the owner's choice: the name points at what it does, batch processing (scheduled pipelines) woven together with data streams.
- No store or package had been released under either earlier name, so nothing needs migrating.
