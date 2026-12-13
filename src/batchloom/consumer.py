"""Consumer groups: :class:`Consumer`, :class:`GroupInfo` (DECISIONS.md D8, D9).

A consumer group shares a topic's partitions among its members, which may live in
different processes. Each partition has one owner at a time, and the group stores
how far it has read (the committed offset) in the store itself, so a restarted
member continues where the group stopped.

Delivery is at-least-once: offsets are committed after messages are processed, so
messages processed but not yet committed when a member crashes are delivered
again. Handlers should be idempotent.
"""

from __future__ import annotations

import contextlib
import datetime as _dt
import logging
import threading
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Optional, Union

from batchloom import _serde
from batchloom.errors import InvalidArgumentError, StaleGenerationError, StoreClosedError

if TYPE_CHECKING:
    from batchloom.app import Message, Topic

__all__ = ["Consumer", "GroupInfo", "GroupMemberInfo"]

log = logging.getLogger("batchloom")

Duration = Union[_dt.timedelta, int, float]

_STARTS = ("earliest", "latest")


def _seconds(value: Duration, what: str, minimum: float) -> float:
    if isinstance(value, _dt.timedelta):
        sec = value.total_seconds()
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        sec = float(value)
    else:
        raise InvalidArgumentError(f"{what} must be a timedelta or a number of seconds")
    if sec < minimum:
        raise InvalidArgumentError(f"{what} must be at least {minimum} seconds, got {sec}")
    return sec


@dataclass(frozen=True)
class GroupMemberInfo:
    """One live member of a consumer group."""

    id: str
    joined_at: _dt.datetime
    last_heartbeat: _dt.datetime
    session_timeout: float
    #: Partitions the member may process now.
    owned: tuple[int, ...]
    #: Partitions the current assignment gives it (some may still be handing over).
    assigned: tuple[int, ...]


@dataclass(frozen=True)
class GroupInfo:
    """The state of a consumer group, from :meth:`Topic.group_info`."""

    group: str
    topic: str
    generation: int
    created_at: _dt.datetime
    members: list[GroupMemberInfo]
    #: Committed next offset per partition; partitions without a commit are absent.
    committed: dict[int, int]
    #: Messages not yet committed per partition (end offset minus committed offset,
    #: or minus the first retained offset when there is no commit).
    lag: dict[int, int] = field(default_factory=dict)

    @property
    def total_lag(self) -> int:
        return sum(self.lag.values())


def group_info(topic: Topic, group: str) -> GroupInfo:
    raw = topic._backend.group("Describe", {"group": group, "topic": topic.name})
    committed = {int(p): int(o) for p, o in raw["committed"]}
    lag = {}
    for p, (start, end) in enumerate(topic.offsets()):
        lag[p] = max(0, end - max(committed.get(p, start), start))
    members = [
        GroupMemberInfo(
            id=m["id"],
            joined_at=_serde.from_millis(m["joined_ms"]),
            last_heartbeat=_serde.from_millis(m["heartbeat_ms"]),
            session_timeout=m["session_ms"] / 1000,
            owned=tuple(m["owned"]),
            assigned=tuple(m["assigned"]),
        )
        for m in raw["members"]
    ]
    return GroupInfo(
        group=raw["group"],
        topic=raw["topic"],
        generation=raw["generation"],
        created_at=_serde.from_millis(raw["created_ms"]),
        members=members,
        committed=committed,
        lag=lag,
    )


class Consumer:
    """A member of a consumer group reading one topic. Get one with :meth:`Topic.consumer`.

    Call :meth:`poll` to get messages from the partitions this member owns, process
    them, then call :meth:`commit`. A background thread keeps the membership alive
    with heartbeats. Use the consumer as a context manager, or call :meth:`close`,
    to leave the group so its partitions move to other members at once.

    A consumer is meant to be used from one thread.
    """

    def __init__(
        self,
        topic: Topic,
        group: str,
        *,
        session_timeout: Duration = 10.0,
        start: str = "earliest",
        heartbeat_interval: Optional[Duration] = None,
    ) -> None:
        if start not in _STARTS:
            raise InvalidArgumentError(f'start must be "earliest" or "latest", not {start!r}')
        if not isinstance(group, str) or not group:
            raise InvalidArgumentError("group must be a non-empty string")
        self._topic = topic
        self._backend = topic._backend
        self.group = group
        self._session = _seconds(session_timeout, "session_timeout", 0.1)
        if heartbeat_interval is None:
            self._hb_interval = self._session / 3
        else:
            self._hb_interval = _seconds(heartbeat_interval, "heartbeat_interval", 0.01)
            if self._hb_interval >= self._session:
                raise InvalidArgumentError(
                    "heartbeat_interval must be shorter than session_timeout"
                )
        self._start = start

        self._lock = threading.RLock()
        self._member: Optional[str] = None
        self._generation = 0
        self._owned: tuple[int, ...] = ()
        self._assigned: tuple[int, ...] = ()
        self._positions: dict[int, int] = {}
        self._uncommitted: dict[int, int] = {}
        self._needs_sync = True
        self._last_sync = 0.0
        self._rr = 0
        self._closed = False

        self._stop = threading.Event()
        self._join()
        self._hb = threading.Thread(
            target=self._heartbeat_loop, name=f"batchloom-heartbeat-{group}", daemon=True
        )
        self._hb.start()
        topic._app._track(self)

    # -- state ---------------------------------------------------------------

    def __repr__(self) -> str:
        return (
            f"<Consumer group={self.group!r} topic={self._topic.name!r} "
            f"member={self._member!r} owned={list(self._owned)}>"
        )

    @property
    def topic(self) -> Topic:
        return self._topic

    @property
    def member_id(self) -> Optional[str]:
        """This member's id, or ``None`` after :meth:`close`."""
        return self._member

    @property
    def generation(self) -> int:
        """Increases every time the group's membership changes."""
        return self._generation

    @property
    def assignment(self) -> tuple[int, ...]:
        """Partitions this member owns and reads from now."""
        return self._owned

    @property
    def pending(self) -> tuple[int, ...]:
        """Partitions assigned to this member that their previous owner has not released yet."""
        return tuple(p for p in self._assigned if p not in self._owned)

    def position(self, partition: int) -> Optional[int]:
        """The next offset :meth:`poll` will read from ``partition``, if owned."""
        return self._positions.get(partition)

    @property
    def closed(self) -> bool:
        return self._closed

    # -- protocol ------------------------------------------------------------

    def _request(self, **extra: Any) -> dict[str, Any]:
        return {"group": self.group, "topic": self._topic.name, **extra}

    def _join(self) -> None:
        resp = self._backend.group("Join", self._request(session_ms=int(self._session * 1000)))
        self._member = resp["member"]
        self._positions.clear()
        self._uncommitted.clear()
        log.debug("joined group %s as %s", self.group, self._member)
        self._apply(resp)

    def _sync(self) -> None:
        """Heartbeat and release revoked partitions; call only between batches."""
        if self._member is None:
            self._join()
            return
        resp = self._backend.group("Sync", self._request(member=self._member, release=True))
        if not resp["alive"]:
            log.warning(
                "consumer %s of group %s was evicted (no heartbeat within %.1fs); rejoining",
                self._member,
                self.group,
                self._session,
            )
            self._join()
            return
        self._apply(resp)

    def _apply(self, resp: dict[str, Any]) -> None:
        owned = tuple(resp["owned"])
        committed = {int(p): int(o) for p, o in resp["committed"]}
        for p in list(self._positions):
            if p not in owned:
                del self._positions[p]
                self._uncommitted.pop(p, None)
        pin: dict[int, int] = {}
        for p in owned:
            if p in self._positions:
                continue
            if p in committed:
                self._positions[p] = committed[p]
            elif self._start == "latest":
                end = self._topic.offsets()[p][1]
                self._positions[p] = pin[p] = end
            else:
                self._positions[p] = 0  # poll starts at the first retained offset
        self._owned = owned
        self._assigned = tuple(resp["assigned"])
        self._generation = int(resp["generation"])
        self._last_sync = time.monotonic()
        self._needs_sync = bool(self.pending)
        if pin:
            # Record where "latest" started, so a restart does not skip messages
            # published in between.
            self._commit_offsets(pin)

    def _heartbeat_loop(self) -> None:
        while not self._stop.wait(self._hb_interval):
            member = self._member
            if member is None:
                continue
            try:
                resp = self._backend.group("Sync", self._request(member=member, release=False))
            except StoreClosedError:
                return
            except Exception:  # keep heartbeating through transient errors
                log.exception("heartbeat for group %s failed", self.group)
                continue
            assigned = set(resp["assigned"])
            if not resp["alive"] or set(self._owned) != assigned:
                self._needs_sync = True

    # -- reading -------------------------------------------------------------

    def poll(self, max_records: int = 500, *, timeout: float = 0.0) -> list[Message]:
        """Return up to ``max_records`` messages from the partitions this member owns.

        Waits up to ``timeout`` seconds for messages if none are available. Messages
        from one partition are in offset order; a batch may mix partitions.
        Calling ``poll`` tells the group the previous batch is finished, so this is
        where partitions moved to another member are handed over: commit before
        polling again, or those messages are delivered again to the new owner.
        """
        if max_records < 1:
            raise InvalidArgumentError("max_records must be at least 1")
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            with self._lock:
                if self._closed:
                    raise StoreClosedError(f"consumer of group {self.group!r} is closed")
                if self._needs_sync or time.monotonic() - self._last_sync >= self._hb_interval:
                    self._sync()
                batch = self._fetch(max_records)
            if batch:
                return batch
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return []
            if self._stop.wait(min(0.05, remaining)):
                return []

    def _fetch(self, max_records: int) -> list[Message]:
        owned = self._owned
        out: list[Message] = []
        if not owned:
            return out
        n = len(owned)
        for i in range(n):
            p = owned[(self._rr + i) % n]
            msgs = self._topic.poll(p, self._positions[p], max_records=max_records - len(out))
            if msgs:
                self._positions[p] = msgs[-1].offset + 1
                self._uncommitted[p] = self._positions[p]
                out.extend(msgs)
            if len(out) >= max_records:
                break
        self._rr = (self._rr + 1) % n
        return out

    def caught_up(self) -> bool:
        """True if every owned partition has been read to its end and none are pending."""
        with self._lock:
            if self.pending:
                return False
            offsets = self._topic.offsets()
            return all(self._positions.get(p, 0) >= offsets[p][1] for p in self._owned)

    # -- committing ----------------------------------------------------------

    def commit(self) -> None:
        """Commit everything :meth:`poll` has returned so far.

        Raises :class:`~batchloom.errors.StaleGenerationError` if some of those
        partitions moved to another member (or this member was evicted); then
        nothing is committed and the new owner will deliver those messages again.
        """
        with self._lock:
            if not self._uncommitted:
                return
            offsets = dict(self._uncommitted)
            try:
                self._commit_offsets(offsets)
            except StaleGenerationError:
                self._needs_sync = True
                raise
            for p, off in offsets.items():
                if self._uncommitted.get(p) == off:
                    del self._uncommitted[p]

    def _commit_offsets(self, offsets: dict[int, int]) -> None:
        if self._member is None:
            raise StaleGenerationError(f"consumer of group {self.group!r} is not in the group")
        self._backend.group(
            "Commit",
            self._request(member=self._member, offsets=[[p, o] for p, o in offsets.items()]),
        )

    def committed(self) -> dict[int, int]:
        """The group's committed next offset for each partition that has one."""
        return group_info(self._topic, self.group).committed

    # -- lifecycle -----------------------------------------------------------

    def close(self) -> None:
        """Leave the group, so this member's partitions move to others at once.

        Uncommitted messages are not committed. Safe to call more than once.
        """
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._stop.set()
            member, self._member = self._member, None
        if self._hb is not threading.current_thread():
            self._hb.join(timeout=5)
        if member is not None and not self._backend.closed:
            with contextlib.suppress(StoreClosedError):
                self._backend.group("Leave", self._request(member=member))

    def __enter__(self) -> Consumer:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
