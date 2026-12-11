"""Exceptions raised by Batchloom.

Every exception Batchloom raises derives from :class:`BatchloomError`, so one ``except``
clause catches them all.
"""

from __future__ import annotations

__all__ = [
    "BatchloomError",
    "CoreError",
    "CoreLibraryError",
    "CorruptStoreError",
    "IncompatibleStoreError",
    "InvalidArgumentError",
    "NotAStoreError",
    "StaleGenerationError",
    "StoreClosedError",
    "StoreLockedError",
    "TopicExistsError",
    "TopicNotFoundError",
]


class BatchloomError(Exception):
    """Base class for all Batchloom errors."""


class CoreLibraryError(BatchloomError, ImportError):
    """The compiled core library is missing or could not be loaded.

    This usually means Batchloom was installed from a source checkout without Go,
    or the wheel does not match this platform.
    """


class CoreError(BatchloomError):
    """The core reported a failure. The message comes from the core."""


class IncompatibleStoreError(BatchloomError):
    """The store on disk was written by a newer, unknown format version."""


class StaleGenerationError(BatchloomError):
    """A consumer-group member acted on an assignment that a rebalance has replaced."""


class InvalidArgumentError(BatchloomError, ValueError):
    """An argument was rejected, for example a bad topic name or partition number."""


class TopicNotFoundError(BatchloomError, LookupError):
    """The topic does not exist."""


class TopicExistsError(BatchloomError):
    """The topic already exists."""


class StoreLockedError(BatchloomError):
    """Another process (or another open handle) already has the store open."""


class StoreClosedError(BatchloomError):
    """The store has been closed."""


class NotAStoreError(BatchloomError):
    """The directory exists, is not empty, and is not a Batchloom store."""


class CorruptStoreError(BatchloomError):
    """Store metadata could not be read."""
