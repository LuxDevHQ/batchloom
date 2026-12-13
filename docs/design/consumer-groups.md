# Design: multi-process stores and consumer groups (M3)

Status: **written after the fact, for review.** The M3 code (commits `28431cc` and
`dc747e2`) went to `main` before the project's working rules were set. This document
describes what was built, checks it against those rules, and proposes how to close
the gaps. Nothing here has been released to PyPI; 0.1.0a2 does not contain M3.

## Problem

Users want several workers to share a topic's partitions, with each message handled
by one member of a group, and the group's read position stored durably so a
restarted worker resumes where the group stopped. The workers may be threads in one
process or separate processes on one machine.

## Approach as built

### Store sharing (this changes the single-process LOCK)

- `LOCK` at the store root is taken **shared** (it used to be exclusive). Any number of
  processes, and any number of `App`s within one process, can open a store at once.
- Each partition directory gets its own `LOCK` file. Appends, segment rolls, retention
  and recovery hold it exclusively (`flock` on Unix, `LockFileEx` on Windows).
- Before each read or write, a process refreshes its in-memory view of the partition:
  - It scans records past its known end, CRC-checked, so a write still in progress is never returned.
  - It opens segments that another process rolled.
  - It drops segments that another process deleted.
- Only the holder of the partition lock may truncate a torn tail, because only it can
  know no write is in progress.
- On Windows, segment files are opened with `FILE_SHARE_DELETE`, so that retention in one
  process can delete a segment another process has open.

### Consumer groups

- All group state is in `meta.db`. The schema moves from v1 to v2 and adds `group_state`,
  `group_members`, `group_partitions` and `group_offsets`. Every change is one
  `BEGIN IMMEDIATE` SQLite transaction.
- **Membership:** members heartbeat from a background thread, by default every `session_timeout / 3`.
  A member with no heartbeat for `session_timeout` is evicted by whichever member acts next.
- **Assignment:** sticky and deterministic over sorted member IDs, and balanced to
  within one partition. Each membership change bumps the generation.
- **Ownership:** each partition has a *target* (from the assignment) and an *owner* (who
  may process it now). A partition moves to its target only after the owner releases
  it between batches (on its next `poll`), or after the owner is evicted. A commit from
  anyone but the owner raises `StaleGenerationError`.
- **Delivery:** at-least-once. The runner commits after the handler returns.

### API added

- `Topic.consumer(group, session_timeout=10, start="earliest"|"latest", heartbeat_interval=None) -> Consumer`
- `Consumer`: `poll(max_records, timeout=)`, `commit()`, `close()`, `assignment`,
  `pending`, `generation`, `member_id`, `position(p)`, `caught_up()`, `committed()`
- `@topic.consume(group, batch_size=100, session_timeout=10, start=, max_wait=1.0)`
- `App.run(timeout=None)`, `App.run_once(timeout=None)`, `App.stop()`, `App.groups()`
- `Topic.group_info(group) -> GroupInfo`, which reports members, committed offsets and lag
- `GroupNotFoundError`; `StaleGenerationError` is now actually raised

## Checked against the working rules

| Rule | Status | Gap |
|---|---|---|
| 1. Crash/fault tests for write-path and LOCK changes | **Partial** | Existing single-writer kill -9 tests pass. The group tests include kill -9 of a consumer. **Missing:** kill -9 of one *writer* while another process keeps appending to the same partition; a torn tail left by a dead writer and repaired by a live one (`catchUp(truncateTorn)`); a crash during the schema v1→v2 migration. |
| 2. Format changes: version bump, migration, tests opening previous-release stores | **Partial** | The meta schema went v1→v2 with an in-place migration, and newer schemas are refused with `IncompatibleStoreError`. **Missing:** a test that opens a store written by 0.1.0a2. A new partition-level `LOCK` file appears in partition directories; old versions ignore it, but no test proves that. |
| 3. Breaking API changes listed under "Breaking" | **Not met** | A second `open()` of the same store no longer raises `StoreLockedError`. CHANGELOG lists that under "Changed"; it belongs under "Breaking", with the reason. |
| 4. No partial work presented as finished | **Not met on `main`** | The README on `main` still shows the `StoreLockedError` double-open example (now false) and lists consumer groups as "next". |
| 5. Tests, types, docs, changelog, example | **Partial** | Go tests (assignment, handover, eviction, shared stores) and Python tests (single- and multi-process) exist, and the code is typed. **Missing:** README/API docs and a runnable example in `examples/`. |
| 6. Platforms, GIL | Met | CI is green on Linux x86_64/aarch64, macOS and Windows, on Python 3.9 and 3.13. |
| 7. Dependencies | Met | No new dependencies. |

## Failure modes and known risks

- **Clock jumps.** Leases use wall-clock time. A large step of the system clock (NTP, a VM
  resume) can evict live members at once, which is safe but causes redelivery. A
  backwards step can keep a dead member alive longer than `session_timeout`, which
  delays the handover but never duplicates ownership.
- **A stalled but live member.** If a process stops heartbeating (for example its
  heartbeat thread is starved) but keeps processing, it is evicted and another member
  can process the same partition at the same time. Its commit is then refused, so the
  stored offsets stay correct, but the handler may have run twice. This is inherent to
  at-least-once delivery and is documented.
- **Network filesystems.** `flock` and SQLite locking are not reliable on NFS or SMB.
  This is documented as unsupported, but not detected.
- **Windows deletes.** On Windows builds without POSIX delete semantics, a file that is
  delete-pending keeps its name until the last handle closes. A *new* process opening the
  store in that window could fail to open that segment. This is not tested.
- **Cost.** Each append and read does one `fstat` and one `stat` to notice other
  processes' writes; appends also take and release `flock`. Measured single-process
  throughput did not drop: 780k records/s batched writes, 620k/s reads on an M-series Mac.

## The trade-off you asked me to raise: the single-process LOCK

M3 replaced the exclusive store lock with shared mode for everyone. That is the riskiest
part of M3, and the main reason the API change is breaking. The options:

| Option | What it means | For a bank-grade log |
|---|---|---|
| **A. Exclusive by default, shared opt-in** (recommended) | `open(path)` behaves as in 0.1.0a2. `open(path, shared=True)` enables the multi-process mode built in M3. Consumer groups work in both modes; with exclusive mode, members are threads in one process. | No breaking change. The new concurrency code runs only for users who ask for it, so it can mature behind a flag. |
| B. Shared for everyone (as on `main` now) | Simplest API; every user runs the new cross-process code. | Breaking. Every user depends on the newest, least-proven code path. |
| C. Exclusive only | Revert cross-process sharing; consumer groups only within one process. | Safest, but the feature most users asked for (several worker processes) is gone. |

## Proposed remediation (branch `phase-3-hardening`)

1. Implement your choice from the table above (A recommended).
2. Fault tests:
   - kill -9 a writer mid-append while a second process appends, then check no
     acknowledged record is lost and offsets stay contiguous;
   - a torn tail repaired by a live writer;
   - kill -9 during the meta migration.
3. A compatibility test: a fixture store written by the real 0.1.0a2 wheel (committed under
   `tests/fixtures/`), opened by the new code; and a check that 0.1.0a2 refuses a v2 store
   with `IncompatibleStoreError`.
4. CHANGELOG: a "Breaking" section (if option B), or the shared opt-in (if A).
5. README section and API docs for consumer groups, and `examples/consumer_group.py`, runnable and exercised in CI.
6. Detect obvious network filesystems on open and warn (Linux `statfs` magic numbers, macOS `f_fstypename`). Optional; tell me if you want it.

## Test plan (existing + proposed)

- **Go, existing:** assignment balance and stickiness, handover waits for release,
  eviction, leave, offset reset, shared stores see each other's appends/rolls/retention,
  concurrent writers in 3 stores get unique contiguous offsets.
- **Python, existing:** commit/resume, `start="latest"` pinning, rebalance between batches,
  stale commit refused, eviction and rejoin, decorator `run`/`run_once`, handler errors,
  2- and 3-process sharing with an overlap check, kill -9 of a member.
- **Proposed:** items 2 and 3 of the remediation list.

## Open questions

1. Which LOCK option: A, B or C?
2. Should `main` be fixed in place by a PR from `phase-3-hardening`, or should M3 be
   reverted on `main` and re-landed as one reviewed PR?
3. Do you want network-filesystem detection (remediation item 6)?
