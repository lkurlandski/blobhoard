"""blobhoard: a sharded, content-addressed store for large binary objects."""

from importlib.metadata import PackageNotFoundError
from importlib.metadata import version

from blobhoard._errors import BlobhoardError
from blobhoard._errors import ConcurrentCommitError
from blobhoard._errors import FormatError
from blobhoard._errors import IntegrityError
from blobhoard._errors import LockedError
from blobhoard._errors import SnapshotExpiredError
from blobhoard.store import ColumnType
from blobhoard.store import Digest
from blobhoard.store import MetaValue
from blobhoard.store import ObjectInfo
from blobhoard.store import ObjectReader
from blobhoard.store import Ref
from blobhoard.store import SnapshotInfo
from blobhoard.store import Source
from blobhoard.store import Store
from blobhoard.store import Writer
from blobhoard.store import create
from blobhoard.store import open  # noqa: A004 - the module-level entry point, like tarfile.open

try:
    __version__: str = version("blobhoard")
except PackageNotFoundError:  # pragma: no cover - running from an uninstalled tree
    __version__ = "0.0.0+unknown"

__all__ = [
    "BlobhoardError",
    "ColumnType",
    "ConcurrentCommitError",
    "Digest",
    "FormatError",
    "IntegrityError",
    "LockedError",
    "MetaValue",
    "ObjectInfo",
    "ObjectReader",
    "Ref",
    "SnapshotExpiredError",
    "SnapshotInfo",
    "Source",
    "Store",
    "Writer",
    "__version__",
    "create",
    "open",
]
