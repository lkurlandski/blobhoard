"""Exceptions raised by blobhoard."""


class BlobhoardError(Exception):
    """Base class of the library's own errors."""


class FormatError(BlobhoardError):
    """A file does not conform to the format, or uses an unsupported version."""


class IntegrityError(BlobhoardError):
    """Stored content does not match its digest or checksum."""


class LockedError(BlobhoardError):
    """Another writer holds the store's lock."""


class ConcurrentCommitError(BlobhoardError):
    """Another writer published the snapshot number this writer tried to publish."""


class SnapshotExpiredError(BlobhoardError):
    """A file of the open snapshot was garbage-collected; reopen the store."""
