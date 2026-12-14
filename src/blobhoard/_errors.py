"""Exceptions raised by blobhoard."""


class BlobhoardError(Exception):
    """Base class of the library's own errors."""


class FormatError(BlobhoardError):
    """A file does not conform to the format, or uses an unsupported version."""


class IntegrityError(BlobhoardError):
    """Stored content does not match its digest or checksum."""
