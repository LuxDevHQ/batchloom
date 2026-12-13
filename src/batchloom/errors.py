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
    "GroupNotFoundError",
    "IncompatibleStoreError",
    "InvalidArgumentError",
    "NotAStoreError",
    "PipelineNotFoundError",
    "RunNotFoundError",
    "StaleGenerationError",
    "StoreClosedError",
    "StoreLockedError",
    "TaskFailedError",
    "TaskNotFoundError",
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
    """A consumer-group member acted on partitions it no longer owns.

    Raised by :meth:`Consumer.commit` after a rebalance moved a partition to another
    member, or after the member was evicted for missing heartbeats. Nothing was
    committed; the messages will be delivered again to the partition's new owner.
    """


class GroupNotFoundError(BatchloomError, LookupError):
    """The consumer group does not exist."""


class InvalidArgumentError(BatchloomError, ValueError):
    """An argument was rejected, for example a bad topic name or partition number."""


class TopicNotFoundError(BatchloomError, LookupError):
    """The topic does not exist."""


class TopicExistsError(BatchloomError):
    """The topic already exists."""


class StoreLockedError(BatchloomError):
    """Another process holds the store's exclusive maintenance lock."""


class StoreClosedError(BatchloomError):
    """The store has been closed."""


class NotAStoreError(BatchloomError):
    """The directory exists, is not empty, and is not a Batchloom store."""


class CorruptStoreError(BatchloomError):
    """Store metadata could not be read."""


class PipelineNotFoundError(BatchloomError, LookupError):
    """No pipeline with that name is registered."""


class RunNotFoundError(BatchloomError, LookupError):
    """No pipeline run with that id exists (it may have been removed after 30 days)."""


class TaskNotFoundError(BatchloomError, LookupError):
    """The run has no task with that name."""


class TaskFailedError(BatchloomError):
    """The task failed (or was skipped because a task it depends on failed).

    ``error`` holds the last attempt's error text, including its traceback.
    """

    def __init__(self, message: str, error: str = "") -> None:
        super().__init__(message)
        self.error = error
