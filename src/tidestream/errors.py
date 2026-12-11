"""Exceptions raised by Tidestream.

Every exception Tidestream raises derives from :class:`TidestreamError`, so one ``except``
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
    "TidestreamError",
    "TopicExistsError",
    "TopicNotFoundError",
]


class TidestreamError(Exception):
    """Base class for all Tidestream errors."""


class CoreLibraryError(TidestreamError, ImportError):
    """The compiled core library is missing or could not be loaded.

    This usually means Tidestream was installed from a source checkout without Go,
    or the wheel does not match this platform.
    """


class CoreError(TidestreamError):
    """The core reported a failure. The message comes from the core."""


class IncompatibleStoreError(TidestreamError):
    """The store on disk was written by a newer, unknown format version."""


class StaleGenerationError(TidestreamError):
    """A consumer-group member acted on an assignment that a rebalance has replaced."""


class InvalidArgumentError(TidestreamError, ValueError):
    """An argument was rejected, for example a bad topic name or partition number."""


class TopicNotFoundError(TidestreamError, LookupError):
    """The topic does not exist."""


class TopicExistsError(TidestreamError):
    """The topic already exists."""


class StoreLockedError(TidestreamError):
    """Another process (or another open handle) already has the store open."""


class StoreClosedError(TidestreamError):
    """The store has been closed."""


class NotAStoreError(TidestreamError):
    """The directory exists, is not empty, and is not a Tidestream store."""


class CorruptStoreError(TidestreamError):
    """Store metadata could not be read."""
