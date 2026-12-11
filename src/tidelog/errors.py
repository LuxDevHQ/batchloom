"""Exceptions raised by Tidelog.

Every exception Tidelog raises derives from :class:`TidelogError`, so one ``except``
clause catches them all.
"""

from __future__ import annotations

__all__ = [
    "CoreError",
    "CoreLibraryError",
    "CorruptStoreError",
    "IncompatibleStoreError",
    "InvalidArgumentError",
    "NotAStoreError",
    "StaleGenerationError",
    "StoreClosedError",
    "StoreLockedError",
    "TidelogError",
    "TopicExistsError",
    "TopicNotFoundError",
]


class TidelogError(Exception):
    """Base class for all Tidelog errors."""


class CoreLibraryError(TidelogError, ImportError):
    """The compiled core library is missing or could not be loaded.

    This usually means Tidelog was installed from a source checkout without Go,
    or the wheel does not match this platform.
    """


class CoreError(TidelogError):
    """The core reported a failure. The message comes from the core."""


class IncompatibleStoreError(TidelogError):
    """The store on disk was written by a newer, unknown format version."""


class StaleGenerationError(TidelogError):
    """A consumer-group member acted on an assignment that a rebalance has replaced."""


class InvalidArgumentError(TidelogError, ValueError):
    """An argument was rejected, for example a bad topic name or partition number."""


class TopicNotFoundError(TidelogError, LookupError):
    """The topic does not exist."""


class TopicExistsError(TidelogError):
    """The topic already exists."""


class StoreLockedError(TidelogError):
    """Another process (or another open handle) already has the store open."""


class StoreClosedError(TidelogError):
    """The store has been closed."""


class NotAStoreError(TidelogError):
    """The directory exists, is not empty, and is not a Tidelog store."""


class CorruptStoreError(TidelogError):
    """Store metadata could not be read."""
