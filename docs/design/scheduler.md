# Design: scheduler, tasks and pipelines (M4)

Status: **built** (approved 13 Dec 2026 with "go on complete m4"; the open questions
were not answered, so the defaults proposed below were used — see "Decisions taken").

## Problem

Users want to run Python functions on a schedule (cron) or on demand, as small
pipelines of dependent steps (`extract → transform → load`), with retries and
timeouts. They need:

- a run that survives crashes;
- finished steps that are never repeated;
- no run created twice when several processes are running.

All of this without a server, in the same store as their event log.

## Approach

### Python: tasks and tracing (D10)

```python
@app.task(retries=2, retry_delay=30, timeout=600)
def extract() -> list[dict]: ...

@app.task
def transform(rows: list[dict]) -> list[dict]: ...

@app.task(executor="process", timeout=3600)
def load(rows: list[dict]) -> int: ...

@app.pipeline(schedule="0 * * * *", timezone="Africa/Nairobi")
def hourly():
    load(transform(extract()))

app.run()          # scheduler + consumers until stopped
app.trigger("hourly")   # one run now
```

- **Tracing.** At registration, the pipeline body runs once in tracing mode. Each task call
  returns a placeholder rather than running, which turns the body into a graph: nodes
  `extract`, `transform`, `load`, with edges from their arguments. Arguments that are not
  placeholders must be msgpack-serializable constants; they are stored in the graph.
- **Calling tasks outside a pipeline.** Outside tracing, calling a task just runs the
  function, so tasks can be unit-tested. Calling the pipeline object outside tracing runs
  the whole body eagerly in the calling thread.
- **What the body can do.** It can only call tasks and pass values between them. Indexing or
  branching on a placeholder raises a clear error at registration.
- **Results** pass between tasks through the store:
  - msgpack by default; `serializer="pickle"` is opt-in per task, because unpickling can
    execute code;
  - results up to 256 KiB are kept in `meta.db`, larger ones in `results/<run>/<node>-<attempt>.bin`
    (written to a temp file, fsynced, then renamed).
- **Run context.** `batchloom.current_run()` inside a task returns the pipeline name, run id,
  logical time, attempt and params.

### Go: state machine (owns all run and task state)

- **Tables (meta schema v3):**
  - `pipelines(name, def, next_due_ms)`
  - `runs(id, pipeline, kind, logical_ms, dedupe UNIQUE, status, def snapshot, params)`
  - `task_runs(run_id, node, status, attempt, worker, lease_ms, not_before_ms, result…)`
- **Graph snapshot.** Each run stores a snapshot of the graph it was created with, so
  changing the code does not affect runs already in flight.
- **Run kinds:** `schedule`, `manual`, `trigger` (M5) and `backfill` (M5).
  - Scheduled and backfill runs share the dedupe key `slot:<pipeline>:<logical_ms>`. A slot
    therefore has at most one run, whichever process (or backfill) creates it first.
- **Task run states:** `waiting → ready → running → success | failed`, plus `skipped` when
  an upstream task failed. A failed attempt with retries left goes back to `ready` with
  `not_before = now + retry_delay`. The run becomes `success` or `failed` once every task
  run has finished.
- **Exports:**
  - `SchedulerRegister`
  - `SchedulerTick`
  - `TaskDone`
  - `RunTrigger`
  - `RunsList`
  - `RunResult`
  - `PipelineList`
- **A tick is one SQLite transaction.** It:
  1. creates runs for due schedule slots;
  2. renews the leases of the caller's in-flight tasks;
  3. expires other workers' leases;
  4. claims up to `capacity` ready task runs for pipelines the caller has registered;
  5. returns them together with their inputs.
- **Leases.** A claimed task run carries a lease (default 30 s, renewed every tick of about
  1 s). If a worker dies, its lease expires, the attempt counts as failed with
  "worker stopped", and the task is retried by whichever process ticks next.
- **TaskDone checks the attempt.** It accepts a result only from the worker and attempt that
  hold the claim. A late result from a timed-out or lost attempt is ignored.
- **Cron parser.** Written in-house, as 5-field cron with names, ranges, steps, `@hourly`-style
  aliases and `@every <duration>`. It is timezone-aware via `time/tzdata`, embedded so that
  Windows works; that adds about 450 KB to the library.
  - Daylight saving: a wall-clock time in a spring-forward gap does not run that day; a
    repeated hour runs once.
- **Missed slots.** By default (`catchup=False`), if the scheduler was down, only the latest
  missed slot runs; `catchup=True` runs every missed slot, at most 100 per tick. Backfill
  (M5) covers history explicitly.

### Execution (D11)

- `batchloom.open(path, executor="thread", max_workers=4)`, overridable per task with
  `@app.task(executor="process")`.
- **Thread tasks:** on timeout the attempt is reported as failed ("timed out after N s")
  and its thread is abandoned. Python cannot kill a thread, so the function may keep
  running in the background, but its result is discarded.
- **Process tasks:** each attempt runs in a fresh *spawned* process, which is required
  because forking a process with the Go runtime loaded is unsafe. On timeout the process
  is terminated. Programs using process tasks need the standard
  `if __name__ == "__main__":` guard, and the error message says so.
- **Shutdown.** `run()` waits for in-flight tasks on stop (Ctrl-C / SIGTERM / `stop()`),
  up to their timeouts. A second Ctrl-C abandons them; their leases expire and they are
  retried elsewhere.

## On-disk changes

- **meta schema v2 → v3:** new tables `pipelines`, `runs` and `task_runs` with indexes,
  migrated in place in one transaction on open. Older builds refuse a v3 store with
  `IncompatibleStoreError`, as v1 builds already do for v2.
- **New directory `results/`** for large task results. Old versions ignore it.
- **Retention.** Finished runs older than 30 days, and their result files, are deleted a
  few at a time during ticks. *Open question 4.*
- Log segment format: unchanged.

## Failure modes

| Failure | Outcome |
|---|---|
| Worker killed (kill -9) mid-task | Lease expires; the attempt counts as failed; the task is retried if it has retries left. Tasks that already finished are not re-run, because their results are committed. |
| Worker killed between the task finishing and `TaskDone` | The task runs again (at-least-once). Tasks with side effects should be idempotent, and the docs will say so. |
| Two processes run the same scheduler | Slot dedupe prevents duplicate runs; claims are atomic, so each attempt runs once. |
| Clock jumps forward | Slots in between are treated as missed (catch-up rules apply); leases may expire early, causing retries. |
| Clock jumps back | Slots may be delayed; no duplicates, because of slot dedupe. |
| Task result not serializable | The attempt fails with a message suggesting `serializer="pickle"`. |
| Code changed while a run is in flight | The run finishes with its snapshot graph. A task removed from the code fails its attempt with "task X is not registered in this process". |
| Crash during the v3 migration | The migration is one SQLite transaction, so it either happens or doesn't. |

## API

- `App.task(fn=None, *, name=None, retries=0, retry_delay=1.0, timeout=None, executor=None, serializer="msgpack")`
- `App.pipeline(fn=None, *, name=None, schedule=None, timezone="UTC", catchup=False)`
- `App.trigger(name, *, params=None) -> int`, which returns the run id
- `App.runs(pipeline=None, *, status=None, limit=20) -> list[RunInfo]`
- `App.run_info(run_id) -> RunInfo`
- `App.result(run_id, task) -> Any`
- `App.pipelines() -> list[PipelineInfo]`
- `batchloom.current_run() -> RunContext`
- `App.run()` and `App.run_once()` from M3 also drive the scheduler.
  - `run_once()` creates runs for slots due since the last tick, executes all runs that are
    active, and returns once they finish.
- `batchloom.open(..., executor="thread", max_workers=4)`.
- **New errors:** `PipelineNotFoundError`, `TaskNotFoundError`; `TaskFailedError` is
  raised by `App.result` for a task that failed.

## Test plan

- **Go:**
  - cron: field parsing, names, steps, aliases, `@every`, DOM/DOW OR rule, timezones,
    daylight-saving gap and overlap (already written);
  - registration validation;
  - slot dedupe across two Stores;
  - catch-up on/off;
  - claim/lease/expire;
  - retry with delay;
  - skipped downstream;
  - stale `TaskDone` ignored;
  - large results stored in files;
  - run cleanup;
  - v2 → v3 migration, and a store from 0.1.0a2 (v1) migrating straight to v3.
- **Python:**
  - tracing (graph shape, constants, misuse errors);
  - direct task calls;
  - thread and process executors;
  - timeouts (the thread is abandoned, the process is terminated);
  - retries;
  - `current_run()`;
  - pickle opt-in;
  - `trigger`, `runs`, `result`;
  - `run_once`;
  - two processes running one pipeline, with no duplicate run or task;
  - **kill -9 mid-pipeline**: completed tasks are not re-run, and the run finishes after
    restart. This is the milestone's "done when".
- **Example:** `examples/hourly_pipeline.py`, run in CI.
- **Docs:** a README section, API docs and a CHANGELOG entry.

## Open questions

1. **Depends on the M3 LOCK decision.** If stores are exclusive by default (option A in
   `consumer-groups.md`), several scheduler processes need `shared=True`. Is that acceptable?
2. **Default lease:** 30 s, and a task killed with its process waits up to that long before
   retrying. Is that OK, or do you want it configurable per app (proposed:
   `app.run(task_lease=30)`)?
3. **Default for missed slots:** latest only (`catchup=False`). Some teams expect every
   missed slot to run; which default do you want?
4. **Run history retention:** 30 days fixed, or configurable per pipeline (`keep_runs=`)?
5. **Pickle opt-in:** acceptable as designed? Or should it not exist at all for
   regulated users? An alternative is to store only msgpack and let users serialize
   themselves.
6. **Thread timeouts:** a timed-out thread task cannot be stopped. Should thread tasks
   with `timeout` set be allowed, or should a timeout force `executor="process"`?

## Decisions taken (open questions left unanswered)

1. Works with the store-sharing mode now on `main` (shared). If option A from
   `consumer-groups.md` is chosen, several scheduler processes will need `shared=True`,
   and process tasks too: a task process re-imports the program, which opens the store.
2. Lease: 30 s default, configurable with `app.run(task_lease=...)`.
3. Missed slots: latest only by default; `catchup=True` per pipeline.
4. Run history: 30 days, fixed.
5. Pickle: opt-in per task, as designed.
6. Thread tasks may have timeouts; the attempt is abandoned and documented as such.

Deviation from the API above: `RunNotFoundError` was added for `App.run_info` on an
unknown id.
