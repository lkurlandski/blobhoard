"""
Store descriptor, snapshot manifests, the commit protocol and the writer lock.

A snapshot is one JSON manifest naming the index files, catalog files and deletion list that
together form a consistent version of the store. Manifests are published with `link(2)`, which
fails if the name exists: a manifest is either absent or complete, and two writers can never
both publish the same number. The `LOCK` file only gives a second writer an early, clear
error; correctness never depends on it.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import secrets
import socket
import time
from collections.abc import Callable
from collections.abc import Iterable
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from pathlib import Path

from blobhoard._errors import BlobhoardError
from blobhoard._errors import ConcurrentCommitError
from blobhoard._errors import FormatError
from blobhoard._errors import LockedError
from blobhoard._errors import SnapshotExpiredError
from blobhoard._index import check_path

__all__ = [
    "FORMAT_VERSION",
    "Column",
    "Manifest",
    "NewerFormatError",
    "Stats",
    "acquire_lock",
    "check_writable",
    "fault",
    "fsync_dir",
    "list_snapshots",
    "missing_file",
    "new_batch_id",
    "publish",
    "read_descriptor",
    "read_manifest",
    "release_lock",
    "write_descriptor",
]

FORMAT_VERSION = (1, 0)
DESCRIPTOR = "blobhoard-store.json"
LOCK = "LOCK"
SNAPSHOTS = "snapshots"
TMP = "tmp"
COLUMN_TYPES = ("INTEGER", "REAL", "TEXT", "BLOB")

_SNAPSHOT_NAME = re.compile(r"([0-9]{10})\.json")
_STORE_ID = re.compile(r"[0-9a-f]{32}")
_SHA256 = re.compile(r"[0-9a-f]{64}")

# NOTE: crash-safety tests set this to a function that kills the process at a named step of
# the commit protocol, then check that the store still opens at a consistent snapshot.
fault_hook: Callable[[str], None] | None = None


def fault(step: str) -> None:
    """
    Call the fault hook, if one is set, at a named step of writing.
    """
    if fault_hook is not None:
        fault_hook(step)


def utc_now() -> str:
    """
    The current time as an RFC 3339 UTC timestamp with second precision.
    """
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def new_batch_id() -> str:
    """
    A new batch identifier: a UTC timestamp, so names sort by creation time, and random hex.
    """
    return time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-" + secrets.token_hex(4)


def fsync_dir(path: str | os.PathLike[str]) -> None:
    """
    Make the entries of a directory (new or removed names) durable.
    """
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_durable(path: Path, data: bytes) -> None:
    """
    Create `path` exclusively with `data` and fsync it; delete it if that fails.
    """
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o644)
    try:
        view = memoryview(data)
        while view:
            view = view[os.write(fd, view) :]
        os.fsync(fd)
    except BaseException:
        path.unlink()  # a partial lock would keep writers out
        raise
    finally:
        os.close(fd)


class NewerFormatError(FormatError):
    """
    A file is not damaged, but of a format version that this version of blobhoard cannot handle.
    """


def _check_version(value: object, what: str) -> tuple[int, int]:
    """
    The format version of a JSON file, if it can be read.
    """
    major, minor = value if isinstance(value, list) and len(value) == 2 else (None, None)
    if not isinstance(major, int) or not isinstance(minor, int):
        raise FormatError(f"{what} has an invalid format_version {value!r}.")
    if major != FORMAT_VERSION[0]:
        raise NewerFormatError(
            f"{what} has format {major}.{minor}, which this version of blobhoard does not "
            f"support (format {FORMAT_VERSION[0]}.x). Upgrade blobhoard."
        )
    return major, minor


def _check_minor(version: tuple[int, int], what: str) -> None:
    if version > FORMAT_VERSION:
        raise NewerFormatError(
            f"{what} has format {version[0]}.{version[1]}. This version of blobhoard can read it, "
            f"but writes only up to format {FORMAT_VERSION[0]}.{FORMAT_VERSION[1]} and would lose "
            f"what a newer version added. Upgrade blobhoard to change the store."
        )


def check_writable(root: Path, manifests: Iterable[Manifest]) -> None:
    """
    Refuse to change a store that a newer minor version of the format was used in (format spec,
    section 3.1): files and members this version does not know would be dropped or deleted.

    Args:
        root: The store.
        manifests: The snapshots that the change starts from. A manifest's version is at least
            that of every file it names, so those files need no check.

    Raises:
        NewerFormatError: The store descriptor or a manifest has a newer minor version.
    """
    path = root / DESCRIPTOR
    _check_minor(_check_version(_load_json(path).get("format_version"), str(path)), str(path))
    for manifest in manifests:
        _check_minor(manifest.version, str(snapshot_path(root, manifest.number)))


def _load_json(path: Path) -> dict[str, object]:
    try:
        data = json.loads(path.read_bytes())
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise FormatError(f"{path} is not valid JSON: {e}") from None
    if not isinstance(data, dict):
        raise FormatError(f"{path} must hold a JSON object.")
    return {str(k): v for k, v in data.items()}


################################################################################
# Store descriptor
################################################################################


def write_descriptor(root: Path, store_id: str) -> None:
    """
    Write the store descriptor of a new store.
    """
    data = {
        "format": "blobhoard-store",
        "format_version": list(FORMAT_VERSION),
        "store_id": store_id,
        "created": utc_now(),
    }
    _write_durable(root / DESCRIPTOR, json.dumps(data, indent=2).encode() + b"\n")


def read_descriptor(root: Path) -> str:
    """
    Validate the store descriptor and return the store id.

    Raises:
        FormatError: `root` is not a store, or one of an unsupported format.
    """
    path = root / DESCRIPTOR
    try:
        data = _load_json(path)
    except FileNotFoundError:
        raise FormatError(f"{root} is not a blobhoard store (it has no {DESCRIPTOR}).") from None
    if data.get("format") != "blobhoard-store":
        raise FormatError(f"{path} is not a blobhoard store descriptor.")
    _check_version(data.get("format_version"), str(path))
    store_id = data.get("store_id")
    if not isinstance(store_id, str) or not _STORE_ID.fullmatch(store_id):
        raise FormatError(f"{path} has an invalid store_id.")
    return store_id


################################################################################
# Manifests
################################################################################


@dataclass(frozen=True, slots=True)
class Column:
    """
    A user metadata column.

    Attributes:
        name: The column name.
        type: One of COLUMN_TYPES.
        indexed: The column has an SQL index.
    """

    name: str
    type: str
    indexed: bool = False


@dataclass(frozen=True, slots=True)
class Stats:
    """
    Exact counts recorded in a manifest (format spec, section 4.1): readers use them instead of
    counting, so writers must keep them exact.

    Attributes:
        objects: Live objects.
        records: Live records.
        stored_bytes: Bytes the live objects occupy in shards.
    """

    objects: int = 0
    records: int = 0
    stored_bytes: int = 0


@dataclass(frozen=True, slots=True)
class Manifest:
    """
    One snapshot manifest.

    Attributes:
        store_id: The store's identifier.
        number: The snapshot number.
        parent: The snapshot it was made from; None for the first.
        created: When it was published (RFC 3339, UTC).
        indexes: Index files, relative to the store root.
        deleted: The deletion list; None if nothing is deleted.
        catalogs: Catalog files, oldest first.
        catalog_sha256: The SHA-256 (hex) of each file in `catalogs`, in the same order.
        schema: The user columns.
        stats: Exact counts.
        message: The message given at commit.
        version: The format version, (major, minor).
    """

    store_id: str
    number: int
    parent: int | None
    created: str
    indexes: tuple[str, ...] = ()
    deleted: str | None = None
    catalogs: tuple[str, ...] = ()
    catalog_sha256: tuple[str, ...] = ()
    schema: tuple[Column, ...] = ()
    stats: Stats = field(default_factory=Stats)
    message: str = ""
    version: tuple[int, int] = FORMAT_VERSION

    def to_json(self) -> bytes:
        data = {
            "format": "blobhoard-snapshot",
            "format_version": list(self.version),
            "store_id": self.store_id,
            "number": self.number,
            "parent": self.parent,
            "created": self.created,
            "indexes": list(self.indexes),
            "deleted": self.deleted,
            "catalogs": list(self.catalogs),
            "catalog_sha256": list(self.catalog_sha256),
            "schema": [{"name": c.name, "type": c.type, "indexed": c.indexed} for c in self.schema],
            "stats": {
                "objects": self.stats.objects,
                "records": self.stats.records,
                "stored_bytes": self.stats.stored_bytes,
            },
            "message": self.message,
        }
        return json.dumps(data, indent=2).encode() + b"\n"


def snapshot_path(root: Path, number: int) -> Path:
    return root / SNAPSHOTS / f"{number:010d}.json"


def missing_file(root: Path, number: int, path: str) -> BlobhoardError:
    """
    The error to raise when `path`, a file of snapshot `number`, does not exist.
    """
    if not snapshot_path(root, number).exists():
        return SnapshotExpiredError(
            f"Snapshot {number} of {root} was garbage-collected; reopen the store or call "
            f"refresh()."
        )
    return FormatError(
        f"{path}, a file of snapshot {number} of {root}, is missing; the store is inconsistent "
        f"(run verify)."
    )


def list_snapshots(root: Path) -> list[int]:
    """
    The numbers of all manifests in the store, ascending (one directory listing).
    """
    numbers = []
    with os.scandir(root / SNAPSHOTS) as entries:
        for entry in entries:
            m = _SNAPSHOT_NAME.fullmatch(entry.name)
            if m:
                numbers.append(int(m.group(1)))
    return sorted(numbers)


def read_manifest(root: Path, number: int, store_id: str) -> Manifest:
    """
    Read and validate a manifest.

    Raises:
        FileNotFoundError: There is no manifest with this number.
        FormatError: The manifest is invalid, of an unsupported format, or of another store.
    """
    path = snapshot_path(root, number)
    data = _load_json(path)
    where = str(path)
    if data.get("format") != "blobhoard-snapshot":
        raise FormatError(f"{where} is not a snapshot manifest.")
    version = _check_version(data.get("format_version"), where)
    if data.get("store_id") != store_id:
        raise FormatError(f"{where} belongs to another store.")
    if data.get("number") != number:
        raise FormatError(f"{where} records number {data.get('number')!r}, not {number}.")
    parent = data.get("parent")
    if parent is not None and (not isinstance(parent, int) or not 0 < parent < number):
        raise FormatError(f"{where} has an invalid parent {parent!r}.")
    try:
        indexes = _paths(data.get("indexes"), ".idx")
        catalogs = _paths(data.get("catalogs"), ".sqlite")
        catalog_sha256 = _checksums(data.get("catalog_sha256"), len(catalogs))
        deleted = data.get("deleted")
        if deleted is not None:
            (deleted,) = _paths([deleted], ".del")
        schema = _schema(data.get("schema"))
    except (TypeError, ValueError) as e:
        raise FormatError(f"{where}: {e}") from None
    stats = data.get("stats")
    names = ("objects", "records", "stored_bytes")
    if not isinstance(stats, dict) or not all(
        isinstance(stats.get(k), int) and not isinstance(stats.get(k), bool) and stats[k] >= 0
        for k in names
    ):
        raise FormatError(f"{where}: stats must hold non-negative integers {', '.join(names)}.")
    counts = {k: int(stats[k]) for k in names}
    created = data.get("created")
    message = data.get("message")
    return Manifest(
        store_id=store_id,
        number=number,
        parent=parent,
        created=created if isinstance(created, str) else "",
        indexes=indexes,
        deleted=deleted,
        catalogs=catalogs,
        catalog_sha256=catalog_sha256,
        schema=schema,
        stats=Stats(**counts),
        message=message if isinstance(message, str) else "",
        version=version,
    )


def _paths(value: object, suffix: str) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise TypeError(f"expected a list of paths, got {value!r}")
    paths = tuple(p for p in value if isinstance(p, str))
    if len(paths) != len(value):
        raise TypeError(f"expected a list of paths, got {value!r}")
    for path in paths:
        check_path(path)
        if not path.endswith(suffix):
            raise ValueError(f"{path!r} does not end with {suffix}")
    return paths


def _checksums(value: object, count: int) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise TypeError("catalog_sha256 must be a list")
    checksums = tuple(c for c in value if isinstance(c, str) and _SHA256.fullmatch(c))
    if not len(checksums) == len(value) == count:
        raise ValueError(f"catalog_sha256 must hold one SHA-256 in hex per catalog, got {value!r}")
    return checksums


def _schema(value: object) -> tuple[Column, ...]:
    if not isinstance(value, list):
        raise TypeError("schema must be a list")
    columns = []
    for item in value:
        if not isinstance(item, dict):
            raise TypeError("schema entries must be objects")
        name, type_, indexed = item.get("name"), item.get("type"), item.get("indexed", False)
        if not isinstance(name, str) or type_ not in COLUMN_TYPES or not isinstance(indexed, bool):
            raise ValueError(f"invalid schema column {item!r}")
        assert isinstance(type_, str)
        columns.append(Column(name, type_, indexed))
    return tuple(columns)


def publish(root: Path, manifest: Manifest) -> None:
    """
    Publish a manifest as snapshot `manifest.number` (format spec, section 4.3). Every file it
    names must already be durable.

    Raises:
        ConcurrentCommitError: A manifest with this number exists; nothing was published.
    """
    tmp = root / TMP / f"snapshot-{manifest.number:010d}-{secrets.token_hex(8)}.json"
    _write_durable(tmp, manifest.to_json())
    fault("manifest-written")
    try:
        os.link(tmp, snapshot_path(root, manifest.number))
    except FileExistsError:
        tmp.unlink()
        raise ConcurrentCommitError(
            f"Snapshot {manifest.number} was published by another writer while this one was "
            f"writing (was the lock broken?). This writer's changes were not published; start a "
            f"new writer and redo them."
        ) from None
    fault("manifest-linked")
    fsync_dir(root / SNAPSHOTS)
    tmp.unlink()


################################################################################
# Writer lock
################################################################################


def acquire_lock(root: Path, *, break_stale: bool = False) -> bytes:
    """
    Create the writer lock and return its content (to recognize it when releasing).

    Args:
        root: The store.
        break_stale: Take over an existing lock, unless it names a process on this host that is
            still running.

    Raises:
        LockedError: The lock is held (and not broken).
    """
    content = (
        json.dumps({"host": socket.gethostname(), "pid": os.getpid(), "started": utc_now()}) + "\n"
    ).encode()
    path = root / LOCK
    for attempt in range(2):
        try:
            _write_durable(path, content)
            return content
        except FileExistsError:
            pass
        try:
            holder = path.read_text(errors="replace").strip()
        except FileNotFoundError:
            continue  # released meanwhile; try again
        if not break_stale or attempt:
            raise LockedError(
                f"Another writer holds the lock of {root}: {holder}. If that writer is no longer "
                f"running, pass break_stale_lock=True."
            )
        if _alive_here(holder):
            raise LockedError(
                f"The lock of {root} is held by a process on this host that is still running: "
                f"{holder}."
            )
        with contextlib.suppress(FileNotFoundError):
            path.unlink()
    raise LockedError(f"Could not take the lock of {root}; another writer took it first.")


def _alive_here(holder: str) -> bool:
    """
    Whether a lock's content names a process on this host that still exists.
    """
    try:
        info = json.loads(holder)
        host, pid = info["host"], info["pid"]
    except (json.JSONDecodeError, KeyError, TypeError):
        return False
    if host != socket.gethostname() or not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def release_lock(root: Path, content: bytes) -> None:
    """
    Remove the lock if it is still the one with `content` (a writer that broke it keeps it).
    """
    path = root / LOCK
    with contextlib.suppress(FileNotFoundError):
        if path.read_bytes() == content:
            path.unlink()


def remove_quietly(paths: Sequence[Path]) -> None:
    """
    Delete files that may or may not exist.
    """
    for path in paths:
        with contextlib.suppress(FileNotFoundError):
            path.unlink()
