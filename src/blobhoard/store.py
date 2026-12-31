"""
Stores: opening, reading and writing snapshots.

A `Store` is a read-only view of one snapshot. Reading by key goes key -> catalog -> digest ->
index -> shard, offset, size -> one `pread`. A `Writer` holds the store's lock, writes new
shards, an index file, a catalog file and possibly a deletion list, and publishes them together
as the next snapshot.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import math
import os
import random
import secrets
import threading
from collections import Counter
from collections import OrderedDict
from collections import deque
from collections.abc import Buffer
from collections.abc import Callable
from collections.abc import Generator
from collections.abc import Iterable
from collections.abc import Iterator
from collections.abc import Mapping
from collections.abc import Sequence
from concurrent.futures import Future
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from dataclasses import replace
from pathlib import Path
from types import TracebackType
from typing import IO
from typing import TYPE_CHECKING
from typing import BinaryIO
from typing import Literal
from typing import Self
from typing import override

import numpy as np

from blobhoard import _catalog
from blobhoard import _fork
from blobhoard import _index
from blobhoard import _maintain
from blobhoard import _shard
from blobhoard import _snapshot
from blobhoard import _verify
from blobhoard import _zip
from blobhoard import _zstd
from blobhoard._catalog import MetaValue
from blobhoard._catalog import Record
from blobhoard._errors import FormatError
from blobhoard._errors import IntegrityError
from blobhoard._snapshot import Column
from blobhoard._snapshot import Manifest
from blobhoard._snapshot import Stats
from blobhoard._view import View

if TYPE_CHECKING:
    from blobhoard.ingest import IngestSource
    from blobhoard.select import Selection
    from blobhoard.stream import Stream

__all__ = [
    "ColumnType",
    "Digest",
    "GcReport",
    "MetaValue",
    "ObjectInfo",
    "ObjectReader",
    "Problem",
    "RecordInfo",
    "Ref",
    "SnapshotInfo",
    "Source",
    "Store",
    "VerifyReport",
    "Writer",
    "create",
    "open",
]

type ColumnType = type[int] | type[float] | type[str] | type[bytes]
type Source = Buffer | BinaryIO | os.PathLike[str]

_SQL_TYPES: dict[type, str] = {int: "INTEGER", float: "REAL", str: "TEXT", bytes: "BLOB"}
_PY_TYPES: dict[str, ColumnType] = {"INTEGER": int, "REAL": float, "TEXT": str, "BLOB": bytes}

# Read size when streaming sources into the store.
SOURCE_BLOCK = 8 << 20
SEEK_TABLE_CACHE = 1024
DEFAULT_OPEN_SHARDS = 16
DIGEST_KEY_LENGTH = 64  # a digest in hex, the key of an object put without one
# Bytes per hint to the kernel. Linux cuts a longer hint off at the device's read-ahead size,
# which is 128 KiB by default.
HINT_BLOCK = 128 << 10
# Reads of more bytes than this are not done ahead: they are sequential already, and would take
# much memory.
AHEAD_LARGEST = 64 << 20
# Objects looked up ahead of the one being read at most, whatever their size.
MAX_AHEAD = 64

# NOTE: one cache per process, shared by every Store, so that many stores (or many reopenings
# of one) never hold more than its capacity of descriptors.
_SHARDS = _shard.ShardFiles()


################################################################################
# Identity
################################################################################


class Digest:
    """
    SHA-256 digest of an object's original content: the identity of the content.

    Methods that take a `Ref` interpret a `str` as a user key and a `Digest` as content
    identity, so there is never any doubt about which one is meant.

    Args:
        raw: The 32 digest bytes.

    Raises:
        ValueError: `raw` is not 32 bytes.
    """

    __slots__ = ("_raw",)

    def __init__(self, raw: bytes, /) -> None:
        raw = bytes(raw)
        if len(raw) != 32:
            raise ValueError(f"A digest is 32 bytes, got {len(raw)}.")
        self._raw = raw

    @classmethod
    def from_hex(cls, text: str, /) -> Self:
        """
        Parse the 64-character hexadecimal form.
        """
        if len(text) != 64:
            raise ValueError(f"A hex digest has 64 characters, got {len(text)}.")
        return cls(bytes.fromhex(text))

    @classmethod
    def of(cls, data: Buffer, /) -> Self:
        """
        The digest of in-memory data.
        """
        return cls(hashlib.sha256(data).digest())

    def hex(self) -> str:
        """
        The 64-character hexadecimal form.
        """
        return self._raw.hex()

    def __bytes__(self) -> bytes:
        return self._raw

    @override
    def __eq__(self, other: object, /) -> bool:
        return isinstance(other, Digest) and other._raw == self._raw

    def __lt__(self, other: Digest, /) -> bool:
        return self._raw < other._raw

    @override
    def __hash__(self) -> int:
        return hash(self._raw)

    @override
    def __repr__(self) -> str:
        return f"Digest.from_hex({self.hex()!r})"

    @override
    def __reduce__(self) -> tuple[type[Digest], tuple[bytes]]:
        return (Digest, (self._raw,))


type Ref = str | Digest


@dataclass(frozen=True, slots=True)
class ObjectInfo:
    """
    Location and size of one stored object, plus the record when looked up by key.

    Attributes:
        digest: The object's content digest.
        size: Original size in bytes.
        stored_size: Bytes occupied in the shard (after compression, without headers).
        compressed: The object is stored zstd-compressed.
        key: The key used for the lookup; None when looked up by digest.
        meta: The record's metadata columns; None when looked up by digest.
    """

    digest: Digest
    size: int
    stored_size: int
    compressed: bool
    key: str | None
    meta: Mapping[str, MetaValue] | None


@dataclass(frozen=True, slots=True)
class RecordInfo:
    """
    One record: a key, the object it names and its metadata (see `Store.records`).

    Attributes:
        key: The record's key.
        digest: The digest of the object it names.
        size: Original size of the object in bytes.
        meta: Every schema column; None where the record has no value.
    """

    key: str
    digest: Digest
    size: int
    meta: Mapping[str, MetaValue]


@dataclass(frozen=True, slots=True)
class SnapshotInfo:
    """
    Summary of one snapshot, from its manifest.

    Attributes:
        number: The snapshot number.
        parent: The snapshot it was made from; None for the first.
        created: When it was published (RFC 3339, UTC).
        objects: Live objects.
        records: Live records.
        stored_bytes: Bytes the live objects occupy in shards.
        message: The message given at commit.
    """

    number: int
    parent: int | None
    created: str
    objects: int
    records: int
    stored_bytes: int
    message: str


@dataclass(frozen=True, slots=True)
class Problem:
    """
    One problem found by `Store.verify`.

    Attributes:
        path: The file concerned, relative to the store root.
        message: What is wrong.
        digest: The object concerned, if the problem is about one.
    """

    path: str
    message: str
    digest: Digest | None


@dataclass(frozen=True, slots=True)
class VerifyReport:
    """
    The result of `Store.verify`.

    Attributes:
        level: The level that was checked.
        objects_checked: Objects examined (hashed, at level "full").
        bytes_checked: Bytes of content read and hashed (level "full" only).
        problems: Everything found; empty if the store is sound.
    """

    level: str
    objects_checked: int
    bytes_checked: int
    problems: list[Problem]

    @property
    def ok(self) -> bool:
        """
        Whether no problems were found.
        """
        return not self.problems


@dataclass(frozen=True, slots=True)
class GcReport:
    """
    The result of `Writer.gc`.

    Attributes:
        snapshots_removed: Numbers of the snapshots removed.
        files_removed: Files deleted, manifests included.
        bytes_freed: Bytes of the files deleted.
    """

    snapshots_removed: list[int]
    files_removed: int
    bytes_freed: int


################################################################################
# Opening and creating
################################################################################


def create(
    path: str | os.PathLike[str],
    *,
    schema: Mapping[str, ColumnType] | None = None,
    indexed: Sequence[str] = (),
) -> Store:
    """
    Create an empty store at `path` and open it.

    Args:
        path: The store directory; it must not exist (its parent must).
        schema: Typed, nullable metadata columns, by name: int, float, str or bytes.
        indexed: Columns that get an SQL index, which speeds up filters on them.

    Returns:
        The store, at its first (empty) snapshot.

    Raises:
        FileExistsError: `path` exists.
        ValueError: A column name or type is invalid, or `indexed` names an unknown column.
    """
    schema = dict(schema or {})
    columns = []
    for name, type_ in schema.items():
        columns.append(_column(name, type_, indexed=name in indexed))
    unknown = set(indexed) - set(schema)
    if unknown:
        raise ValueError(f"indexed names columns not in the schema: {sorted(unknown)}.")

    root = Path(path)
    root.mkdir()
    for sub in ("snapshots", "shards", "index", "catalog", "tmp"):
        (root / sub).mkdir()
    store_id = secrets.token_hex(16)
    manifest = Manifest(
        store_id=store_id,
        number=1,
        parent=None,
        created=_snapshot.utc_now(),
        schema=tuple(columns),
        message="create",
    )
    _snapshot.publish(root, manifest)
    # NOTE: the descriptor comes last, so a store whose creation was interrupted is reported as
    # "not a blobhoard store" rather than opened half-made.
    _snapshot.write_descriptor(root, store_id)
    _snapshot.fsync_dir(root)
    with contextlib.suppress(PermissionError):  # a parent that may be written but not listed
        _snapshot.fsync_dir(root.parent)
    return Store(root)


def _column(name: str, type_: ColumnType, *, indexed: bool) -> Column:
    _catalog.check_column_name(name)
    if type_ not in _SQL_TYPES:
        raise ValueError(f"Column {name!r} has type {type_!r}; use int, float, str or bytes.")
    return Column(name, _SQL_TYPES[type_], indexed)


def open(  # noqa: A001 - mirrors builtins.open on purpose, as tarfile.open and zipfile do
    path: str | os.PathLike[str],
    *,
    snapshot: int | None = None,
    verify_reads: bool = False,
) -> Store:
    """
    Open a store for reading at its newest snapshot, or at `snapshot`.

    Opening reads the descriptor, lists `snapshots/` once, and reads the manifest and its index
    files, whatever the store's size. Shards and catalog files are opened on first use.

    Args:
        path: The store directory.
        snapshot: The snapshot number to open; the newest by default.
        verify_reads: Check the SHA-256 of every object read whole (`get`, `copy_to`, `Item.read`).

    Warning:
        Without `verify_reads`, damaged files go unnoticed and their content is returned as it is.
        Run `Store.verify("full")` after copying a store.

    Raises:
        FormatError: `path` is not a store, or uses an unsupported format version.
        FileNotFoundError: The requested snapshot does not exist.
    """
    return Store(path, snapshot=snapshot, verify_reads=verify_reads)


################################################################################
# Store
################################################################################


class Store:
    """
    A read-only view of one snapshot of a store. Thread-safe.

    Create one with `blobhoard.open` or `blobhoard.create`. It does not see later changes until
    `refresh`. A store may be created before
    `fork`: each process reopens its own file handles on first use. It pickles by path and
    snapshot number.
    """

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        snapshot: int | None = None,
        verify_reads: bool = False,
    ) -> None:
        # NOTE: absolute, because files are opened on first use, in worker processes too, and the
        # program may have changed its current directory by then.
        self._root = Path(path).absolute()
        self._store_id = _snapshot.read_descriptor(self._root)
        self._verify_reads = verify_reads
        self._view = View.load(self._root, self._store_id, snapshot)
        self._lock = _fork.new_lock()
        self._tables: OrderedDict[tuple[str, int], _zstd.SeekTable] = OrderedDict()

    @override
    def __reduce__(self) -> tuple[object, tuple[str, int, bool]]:
        return (_reopen, (str(self._root), self.snapshot, self._verify_reads))

    @property
    def path(self) -> str:
        """
        The store directory, as an absolute path.
        """
        return str(self._root)

    @property
    def store_id(self) -> str:
        """
        The store's random identifier, set when it was created.
        """
        return self._store_id

    @property
    def snapshot(self) -> int:
        """
        The snapshot this view reads. It does not change until `refresh`.
        """
        return self._view.manifest.number

    @property
    def schema(self) -> Mapping[str, ColumnType]:
        """
        The user metadata columns and their types.
        """
        return {c.name: _PY_TYPES[c.type] for c in self._view.manifest.schema}

    def refresh(self) -> bool:
        """
        Move to the newest snapshot.

        Returns:
            Whether the snapshot changed.
        """
        numbers = _snapshot.list_snapshots(self._root)
        if numbers and numbers[-1] != self.snapshot:
            self._view = View.load(self._root, self._store_id, numbers[-1])
            return True
        return False

    def snapshots(self) -> list[SnapshotInfo]:
        """
        All retained snapshots, oldest first.
        """
        infos = []
        for number in _snapshot.list_snapshots(self._root):
            try:
                m = _snapshot.read_manifest(self._root, number, self._store_id)
            except FileNotFoundError:
                continue  # removed meanwhile
            infos.append(
                SnapshotInfo(
                    number=m.number,
                    parent=m.parent,
                    created=m.created,
                    objects=m.stats.objects,
                    records=m.stats.records,
                    stored_bytes=m.stats.stored_bytes,
                    message=m.message,
                )
            )
        return infos

    def verify(
        self, level: Literal["quick", "structure", "full"] = "quick", *, jobs: int = 1
    ) -> VerifyReport:
        """
        Check this snapshot and report every problem found (it raises only for invalid
        arguments).

        Args:
            level: "quick": every file the snapshot uses exists with the expected size, index
                files and the deletion list pass their checksums and structural checks, and
                the manifest's object and byte counts are right; reads every index file.
                "structure": also compares every shard's central directory with the index,
                checks catalog files against their checksums and with SQLite, checks that every
                record references an object and every object is referenced, and the record count;
                reads every catalog file. "full": also reads and hashes every object.
            jobs: Threads that hash objects at level "full", one shard at a time each.
        """
        found = _verify.verify(self._view, level, jobs=jobs)
        problems = [
            Problem(path, message, Digest(digest) if digest is not None else None)
            for path, message, digest in found.problems
        ]
        return VerifyReport(level, found.objects_checked, found.bytes_checked, problems)

    def writer(
        self,
        *,
        on_conflict: Literal["error", "replace", "skip"] = "error",
        compress: bool = False,
        compression_level: int = _zstd.DEFAULT_LEVEL,
        frame_size: int = _zstd.DEFAULT_FRAME_SIZE,
        shard_size: int = 2 << 30,
        chunk_size: int = _index.DEFAULT_CHUNK_SIZE,
        alignment: int = _zip.DEFAULT_ALIGNMENT,
        expected_bytes: int | None = None,
        max_open_shards: int = 256,
        seed: int | None = None,
        commit_every: int | None = None,
        break_stale_lock: bool = False,
        message: str = "",
    ) -> Writer:
        """
        Start writing a new snapshot based on the newest one (take the writer lock).

        Args:
            on_conflict: What `put` does when a key exists with *different* content: raise
                ValueError, replace the record, or keep the existing record. Same content is
                never written twice.
            compress: Default for `put`: compress objects with zstd (True) or store them raw
                (False, needs no zstd support). Raw objects allow zero-copy `view` and are
                extracted by every ZIP tool.
            compression_level: zstd level.
            frame_size: Original bytes per zstd frame; a byte range of a compressed object
                costs only the frames that overlap it. Larger frames compress slightly better.
            shard_size: A shard is closed once it holds at least this many bytes.
            chunk_size: The streaming read unit recorded in the index.
            alignment: Alignment of object data in shards, a power of two up to 32 KiB.
            expected_bytes: Roughly how much will be written. Decides how many shards are filled
                at once: enough to hold this much, or `commit_every` if that is less, up to
                `max_open_shards` (16 if not given). Each object goes to one of them at random.
            max_open_shards: Cap on the shards open at once.
            seed: Makes placement reproducible.
            commit_every: Publish an intermediate snapshot after this many bytes of new
                objects, so an interrupted ingest loses at most that much work.
            break_stale_lock: Take over the lock of a writer that is no longer running. Refused
                if it still runs on this machine.
            message: Recorded in the snapshots this writer publishes.

        Warning:
            A writer on another machine cannot be checked, so make sure that it is gone before
            you break its lock. If it is not, only one of the two can commit, and the other
            loses its work.

        Raises:
            LockedError: Another writer holds the lock.
            FormatError: The store was written to by a newer version of blobhoard, which this
                version can read but not change.
            ValueError: An option is out of range.
        """
        return Writer(
            self,
            on_conflict=on_conflict,
            compress=compress,
            compression_level=compression_level,
            frame_size=frame_size,
            shard_size=shard_size,
            chunk_size=chunk_size,
            alignment=alignment,
            expected_bytes=expected_bytes,
            max_open_shards=max_open_shards,
            seed=seed,
            commit_every=commit_every,
            break_stale_lock=break_stale_lock,
            message=message,
        )

    def close(self) -> None:
        """
        Close the catalog files. Shards stay in the per-process cache.
        """
        self._view.catalogs.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, t: type[BaseException] | None, e: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.close()

    ############################################################################
    # Lookup
    ############################################################################

    def _resolve(self, view: View, ref: Ref) -> tuple[bytes, Record | None]:
        """
        The digest of `ref`, and its record if `ref` is a key.

        Raises:
            KeyError: The snapshot has no such key or object.
            TypeError: `ref` is neither a str nor a Digest.
        """
        if isinstance(ref, str):
            record = view.catalogs.lookup(ref)
            if record is None:
                raise KeyError(ref)
            return record.digest, record
        if isinstance(ref, Digest):
            return bytes(ref), None
        raise TypeError(f"A ref is a key (str) or a Digest, got {type(ref).__name__}.")

    def _locate(
        self, ref: Ref, view: View | None = None
    ) -> tuple[View, bytes, Record | None, str, _shard.Location]:
        view = self._view if view is None else view
        digest, record = self._resolve(view, ref)
        found = view.locate(digest)
        if found is None:
            if record is not None:
                raise FormatError(
                    f"Key {ref!r} names object {digest.hex()}, which the snapshot does not "
                    f"locate; the store is inconsistent (run verify)."
                )
            raise KeyError(ref)
        return view, digest, record, *found

    def _open_shard(self, view: View, path: str) -> _shard.OpenShard:
        """
        A shard of `view` from the cache. Keep the result in a variable until the last read: the
        cache may drop the shard at any time, and it is closed when nothing refers to it.
        """
        try:
            return _SHARDS.open(view.file(path))
        except FileNotFoundError:
            raise _snapshot.missing_file(view.root, view.manifest.number, path) from None

    def _seek_table(self, fd: int, path: str, loc: _shard.Location) -> _zstd.SeekTable:
        cache_key = (path, loc.data_offset)
        with self._lock:
            table = self._tables.get(cache_key)
            if table is not None:
                self._tables.move_to_end(cache_key)
                return table
        table = _shard.seek_table(fd, loc)
        with self._lock:
            self._tables[cache_key] = table
            while len(self._tables) > SEEK_TABLE_CACHE:
                self._tables.popitem(last=False)
        return table

    def __len__(self) -> int:
        """
        The number of records (keys), from the manifest: no catalog is read.
        """
        return self._view.manifest.stats.records

    def __contains__(self, ref: object, /) -> bool:
        view = self._view
        if isinstance(ref, str):
            return view.catalogs.lookup(ref) is not None
        if isinstance(ref, Digest):
            return view.locate(bytes(ref)) is not None
        return False

    def stat(self, ref: Ref, /) -> ObjectInfo:
        """
        Size, location and metadata of an object.

        Raises:
            KeyError: The snapshot has no such key or object.
        """
        _, digest, record, _, loc = self._locate(ref)
        return ObjectInfo(
            digest=Digest(digest),
            size=loc.size,
            stored_size=loc.stored_size,
            compressed=loc.method == _zip.METHOD_ZSTD,
            key=record.key if record else None,
            meta=dict(record.meta) if record else None,
        )

    def meta(self, key: str, /) -> Mapping[str, MetaValue]:
        """
        The metadata columns of a key's record.

        Raises:
            KeyError: The snapshot has no such key.
        """
        record = self._view.catalogs.lookup(key)
        if record is None:
            raise KeyError(key)
        return dict(record.meta)

    def keys(self, digest: Digest, /) -> list[str]:
        """
        All keys whose content is `digest` (more than one after deduplication), sorted.
        """
        return self._view.catalogs.keys_for(bytes(digest))

    def records(
        self,
        where: str | None = None,
        params: Sequence[MetaValue] | Mapping[str, MetaValue] = (),
        *,
        prefix: str | None = None,
    ) -> Iterator[RecordInfo]:
        """
        List the records (keys) of the snapshot, in key order (by Unicode code point).

        >>> for r in store.records("label = ?", (3,), prefix="train/"):
        ...     print(r.key, r.size)

        Records are streamed from the catalog: memory does not depend on their number, and the
        objects themselves are not read. To read many objects, use `select` and `stream`, which
        read them in an efficient order.

        Args:
            where: An SQL `WHERE` fragment over `key`, `size` and the schema columns, as for
                `select`, but tested per record: a key whose content is also stored under a
                matching key is not listed for that.
            params: Values bound to the fragment's placeholders.
            prefix: Only keys starting with this; the rest of the catalog is not read.

        Raises:
            ValueError: The fragment is not valid SQL for this schema. This and errors in
                reading the catalog are raised while iterating.
        """
        if where is not None and not isinstance(where, str):
            raise TypeError(f"where must be a str or None, got {type(where).__name__}.")
        if isinstance(params, (str, bytes)):
            raise TypeError("params must be a sequence or a mapping of values, not a str or bytes.")
        return self._iter_records(self._view, where, params, prefix)

    def _iter_records(
        self,
        view: View,
        where: str | None,
        params: Sequence[MetaValue] | Mapping[str, MetaValue],
        prefix: str | None,
    ) -> Iterator[RecordInfo]:
        names = [c.name for c in view.manifest.schema]
        for key, digest, (size, *values) in view.catalogs.query(
            where, params, prefix=prefix, columns=("size", *names), ordered=True
        ):
            assert isinstance(size, int)
            yield RecordInfo(key, Digest(digest), size, dict(zip(names, values, strict=True)))

    ############################################################################
    # Selection and streaming
    ############################################################################

    def select(
        self,
        where: str | None = None,
        params: Sequence[MetaValue] | Mapping[str, MetaValue] = (),
        *,
        keys: Iterable[str] | None = None,
    ) -> Selection:
        """
        Select objects by an SQL `WHERE` fragment over `key`, `size` and the schema columns,
        and/or by an explicit list of keys. An object is selected if any of its records matches.

        >>> sel = store.select("source = :src AND size < :max", {"src": "web", "max": 1 << 30})

        Parameters are always bound, never interpolated, and must be int, float, str or None.
        Catalog files are opened read-only, so a fragment cannot modify the store. Filters on
        indexed columns are fast; others scan the catalog, so save large selections and load
        them in later jobs.

        Raises:
            ValueError: The fragment is not valid SQL for this schema.
        """
        from blobhoard.select import _run_select  # noqa: PLC0415 - select.py imports this module

        return _run_select(self, self._view, where, params, keys)

    def all(self) -> Selection:
        """
        Every object of the snapshot (no catalog query; streams it without materializing rows).
        """
        from blobhoard.select import _select_all  # noqa: PLC0415 - select.py imports this module

        return _select_all(self, self._view)

    def stream(
        self,
        selection: Selection | None = None,
        *,
        shuffle: Literal["chunks", "exact", "none"] = "chunks",
        seed: int = 0,
        epoch: int = 0,
        rank: int | None = None,
        world_size: int | None = None,
        worker: int | None = None,
        num_workers: int | None = None,
        uneven: Literal["truncate", "repeat", "allow"] = "truncate",
        window: int = 4,
        prefetch_bytes: int = 256 << 20,
        prefetch_threads: int = 4,
        read_size: int | None = None,
    ) -> Stream:
        """
        Iterate over a selection (default: every object), partitioned and shuffled.

        The order is a pure function of (selection, shuffle, window, seed, epoch, rank,
        world_size, num_workers, uneven): rerunning with the same arguments yields the same
        items, on any machine. (A stream resumed with another world size, number of workers or
        batch size continues in a new order: see `Stream.load_state_dict`.)

        Partitioning: `rank`/`world_size` default to the `RANK`/`WORLD_SIZE` environment
        variables (else 0/1). `num_workers` splits each rank's share between that many workers;
        `worker` picks one of them (as in a data loader's worker process), and `worker=None`
        iterates the whole rank, taking items from its workers in turn.

        `shuffle="chunks"` (default) visits the selected objects of the index's chunks (about
        64 MiB of physically adjacent objects, each read front to back) in a random order,
        and mixes the objects of `window` consecutive chunks of a worker. This gives
        near-IID items at sequential-read speed, unless the data was written in a systematic
        order (see `reshuffle` in `Writer.optimize`). `"exact"` is
        a uniform permutation of all objects at one read per object; `"none"` reads in
        physical order.

        Memory: mixing a window holds all of its chunks, so a worker uses about `window` chunks
        (64 MiB each by default) plus `prefetch_bytes`: about 512 MiB at the defaults, whatever
        the object size (objects above 64 MiB are read only when used). A larger `window` mixes
        more objects from more shards at a cost of one chunk of memory per step.

        Speed: these depend on the disk or file system, and never change the items or their order.
        `prefetch_threads` is the number of reads a worker has in flight. More can help on network
        file systems; fewer save CPU time when many workers already keep the disk busy.
        `read_size` is the most bytes asked for in one read (None: a whole chunk, or a whole
        object if objects average 1 MiB or more). If streaming with several workers is slow,
        uneven or heavy on CPU time, try `128 << 10`; without workers that can be slower. Objects
        above 64 MiB are always read whole.

        `uneven` decides what happens when ranks get different counts: `"truncate"` cuts every
        rank to the smallest count (safe for collective operations), `"repeat"` pads ranks by
        repeating their own items, `"allow"` does neither.

        Raises:
            ValueError: Invalid arguments, or a selection of another snapshot.
        """
        from blobhoard.stream import Stream  # noqa: PLC0415 - stream.py imports this module

        return Stream(
            self,
            self.all() if selection is None else selection,
            shuffle=shuffle,
            seed=seed,
            epoch=epoch,
            rank=rank,
            world_size=world_size,
            worker=worker,
            num_workers=num_workers,
            uneven=uneven,
            window=window,
            prefetch_bytes=prefetch_bytes,
            prefetch_threads=prefetch_threads,
            read_size=read_size,
        )

    ############################################################################
    # Reading
    ############################################################################

    def get(self, ref: Ref, /) -> bytes:
        """
        The whole object: one read, plus decompression for compressed objects.

        Holds the object in memory: for objects that may not fit, use `open` or `copy_to`.

        Raises:
            KeyError: The snapshot has no such key or object.
            IntegrityError: With verify_reads, the content does not match its digest.
        """
        view, digest, _, path, loc = self._locate(ref)
        return self._read_whole(view, digest, path, loc)

    def _read_whole(self, view: View, digest: bytes, path: str, loc: _shard.Location) -> bytes:
        shard = self._open_shard(view, path)
        return self._checked(_shard.read_object(shard.fd, loc), digest, path)

    def _checked(self, data: bytes, digest: bytes, path: str) -> bytes:
        """
        The content of a whole object, compared with its digest if the store verifies reads.
        """
        if self._verify_reads and hashlib.sha256(data).digest() != digest:
            raise IntegrityError(f"Object {digest.hex()} in {path} does not match its digest.")
        return data

    def read(self, ref: Ref, offset: int, size: int, /) -> bytes:
        """
        Bytes [offset, offset + size) of the object, clipped to its end.

        For compressed objects only the zstd frames that overlap the range are read and
        decompressed.
        """
        if offset < 0 or size < 0:
            raise ValueError(f"offset and size must be non-negative, got {offset} and {size}.")
        view, _, _, path, loc = self._locate(ref)
        return self._read_part(view, path, loc, offset, size)

    def _read_part(
        self, view: View, path: str, loc: _shard.Location, offset: int, size: int
    ) -> bytes:
        shard = self._open_shard(view, path)
        table = None
        if loc.method == _zip.METHOD_ZSTD and offset < loc.size and size:
            table = self._seek_table(shard.fd, path, loc)
        return _shard.read_range(shard.fd, loc, offset, offset + size, table=table)

    def get_many(
        self,
        refs: Iterable[Ref],
        /,
        *,
        offset: int = 0,
        size: int | None = None,
        prefetch_bytes: int = 64 << 20,
        prefetch_threads: int = 4,
    ) -> Iterator[bytes]:
        """
        The objects of `refs`, or the same range of each, one after another in the order given.

        >>> for key, data in zip(keys, store.get_many(keys), strict=True):
        ...     print(key, len(data))

        Faster than one `get` or `read` after another when the data is not in memory yet: the
        next objects are looked up ahead and read in parallel by threads. A repeated ref gives a
        repeated result.

        Memory: about `prefetch_bytes`, plus the object in use. Objects stored in more than 64 MiB
        are not read ahead, but when their turn comes. `refs` can be a generator of any length. It
        is consumed as reading proceeds, up to 64 refs ahead of the results. All objects come from
        the snapshot the store is at when this is called.

        Args:
            refs: Keys or digests.
            offset: Where to start in every object.
            size: Bytes to read of every object, clipped to its end (None: up to the end).
            prefetch_bytes: About how much is read ahead; the last object read ahead can exceed
                it. 0 reads nothing ahead, takes each ref only when its turn comes, and holds
                only one object at a time.
            prefetch_threads: Reads in flight at most. More can help on network file systems.

        Raises:
            ValueError: An argument is negative, or `prefetch_threads` is less than 1.
            KeyError: The snapshot has no such key or object. Raised while iterating, when the
                ref is looked up, which can be before the results of the refs in front of it.
            IntegrityError: With verify_reads, a whole object does not match its digest. Raised
                when its turn comes.
        """
        if offset < 0 or (size is not None and size < 0):
            raise ValueError(f"offset and size must be non-negative, got {offset} and {size}.")
        if prefetch_bytes < 0:
            raise ValueError(f"prefetch_bytes must be non-negative, got {prefetch_bytes}.")
        if prefetch_threads < 1:
            raise ValueError(f"prefetch_threads must be at least 1, got {prefetch_threads}.")
        return self._iter_many(
            self._view,
            refs,
            offset,
            size,
            prefetch_bytes=prefetch_bytes,
            prefetch_threads=prefetch_threads,
        )

    def _iter_many(
        self,
        view: View,
        refs: Iterable[Ref],
        offset: int,
        size: int | None,
        *,
        prefetch_bytes: int,
        prefetch_threads: int,
    ) -> Iterator[bytes]:
        def locate(ref: Ref) -> tuple[bytes, View, str, _shard.Location]:
            _, digest, _, path, loc = self._locate(ref, view)
            return digest, view, path, loc

        whole = size is None and not offset
        # NOTE: no result read here is kept in a variable, which would hold it while the next one
        # is read.
        for digest, _, path, loc, data in self._read_ahead(
            map(locate, refs), prefetch_bytes, prefetch_threads, offset, size
        ):
            if not whole:
                yield (
                    self._read_part(view, path, loc, offset, loc.size if size is None else size)
                    if data is None
                    else data
                )
            elif data is None:
                yield self._read_whole(view, digest, path, loc)
            else:
                yield self._checked(_shard.decode_object(data, loc), digest, path)

    def _read_ahead[T](
        self,
        objects: Iterable[tuple[T, View, str, _shard.Location]],
        prefetch_bytes: int,
        prefetch_threads: int,
        offset: int = 0,
        size: int | None = None,
    ) -> Iterator[tuple[T, View, str, _shard.Location, bytes | None]]:
        """
        Yield `objects` in order, each with its stored bytes, while threads read those after it,
        about `prefetch_bytes` in all.

        The bytes are None where the caller has to read the object itself: see `_range_ahead`,
        and with `prefetch_bytes=0`.

        Args:
            objects: Anything that stands for an object, with its view, shard and location.
            prefetch_bytes: Objects are taken ahead until this many bytes are being read or wait
                for their turn.
            prefetch_threads: Reads in flight at most.
            offset, size: The range of each object to read.
        """
        objects = iter(objects)
        pending: deque[tuple[tuple[T, View, str, _shard.Location], int, Future[bytes] | None]] = (
            deque()
        )
        ahead = 0
        # The pool starts a thread only when there is a read for it.
        pool = ThreadPoolExecutor(prefetch_threads, thread_name_prefix="blobhoard-prefetch")
        try:
            while True:
                while not pending or (ahead < prefetch_bytes and len(pending) < MAX_AHEAD):
                    found = next(objects, None)
                    if found is None:
                        break
                    _, view, path, loc = found
                    start, n = _range_ahead(loc, offset, size) if prefetch_bytes else (0, 0)
                    future = None
                    if n:
                        shard = self._open_shard(view, path)
                        _announce(shard.fd, start, n)
                        future = pool.submit(_read_shard, shard, start, n)
                    pending.append((found, n, future))
                    ahead += n
                if not pending:
                    return
                found, n, future = pending.popleft()
                ahead -= n
                yield (*found, None if future is None else future.result())
        finally:
            # If the caller stops early, reads that have not started are not worth waiting for.
            pool.shutdown(cancel_futures=True)

    def readinto(self, ref: Ref, buffer: Buffer, /, offset: int = 0) -> int:
        """
        Read object bytes from `offset` into a caller-provided writable buffer (for example a
        pinned tensor), as many as fit or remain.

        Returns:
            The number of bytes read.
        """
        if offset < 0:
            raise ValueError(f"offset must be non-negative, got {offset}.")
        view, _, _, path, loc = self._locate(ref)
        shard = self._open_shard(view, path)
        with memoryview(buffer) as mv, mv.cast("B") as out:
            n = max(0, min(len(out), loc.size - offset))
            if loc.method == _zip.METHOD_STORED:
                _preadinto(shard.fd, out[:n], loc.data_offset + offset)
            elif n:
                table = self._seek_table(shard.fd, path, loc)
                out[:n] = _shard.read_range(shard.fd, loc, offset, offset + n, table=table)
        return n

    def view(self, ref: Ref, /) -> memoryview:
        """
        Zero-copy read-only view of an uncompressed object, backed by `mmap`.

        With the default 4 KiB alignment the view starts on a page boundary, so
        `numpy.frombuffer` works with any dtype. The shard stays mapped while the view exists.

        Raises:
            ValueError: The object is compressed.
        """
        view, digest, _, path, loc = self._locate(ref)
        if loc.method != _zip.METHOD_STORED:
            raise ValueError(
                f"Object {digest.hex()} is compressed, so it cannot be viewed without copying; "
                f"use get, read or open."
            )
        self._open_shard(view, path)  # reports a missing shard clearly
        mapped = memoryview(_SHARDS.map(view.file(path)))
        end = loc.data_offset + loc.size
        if end > len(mapped):
            raise FormatError(f"Shard {path} is truncated: object {digest.hex()} ends at {end}.")
        return mapped[loc.data_offset : end]

    def open(self, ref: Ref, /) -> ObjectReader:
        """
        A seekable, read-only binary file object for the object. Memory use is bounded by one
        zstd frame whatever the object's size.
        """
        view, digest, _, path, loc = self._locate(ref)
        shard = self._open_shard(view, path)
        table = self._seek_table(shard.fd, path, loc) if loc.method == _zip.METHOD_ZSTD else None
        return ObjectReader(shard, loc, Digest(digest), table)

    def copy_to(self, ref: Ref, dest: str | os.PathLike[str] | IO[bytes], /) -> int:
        """
        Stream the object to a path (created or truncated) or a writable binary file, in
        pieces of at most 8 MiB.

        Returns:
            The number of bytes written.

        Raises:
            IntegrityError: With verify_reads, the content does not match its digest (the
                destination then holds the bad content).
        """
        view, digest, _, path, loc = self._locate(ref)
        shard = self._open_shard(view, path)
        sha = hashlib.sha256() if self._verify_reads else None
        written = 0
        with (
            Path(dest).open("wb")
            if isinstance(dest, (str, os.PathLike))
            else contextlib.nullcontext(dest) as out
        ):
            for piece in _shard.iter_object(shard.fd, loc):
                _write_fully(out, piece)
                if sha is not None:
                    sha.update(piece)
                written += len(piece)
        if sha is not None and sha.digest() != digest:
            raise IntegrityError(f"Object {digest.hex()} in {path} does not match its digest.")
        return written


def _range_ahead(loc: _shard.Location, offset: int, size: int | None) -> tuple[int, int]:
    """
    Where in its shard a range of an object is stored, if it should be read ahead.

    Returns:
        Position and length. The length is 0 for an empty range, for more than `AHEAD_LARGEST`
        bytes, and for a part of a compressed object, whose place is known only after reading the
        frame table.
    """
    if loc.method == _zip.METHOD_ZSTD and (offset or size is not None):
        return 0, 0
    stop = loc.stored_size if size is None else min(offset + size, loc.stored_size)
    n = stop - offset
    return (loc.data_offset + offset, n) if 0 < n <= AHEAD_LARGEST else (0, 0)


def _announce(fd: int, start: int, size: int) -> None:
    """
    Tell the kernel that a range of a file will be read soon, so that it starts fetching it.

    This gets reads going that still wait for a thread. Some file systems, such as Lustre, ignore
    it, and only the threads help there.
    """
    for at in range(start, start + size, HINT_BLOCK):
        os.posix_fadvise(fd, at, min(HINT_BLOCK, start + size - at), os.POSIX_FADV_WILLNEED)


def _read_shard(shard: _shard.OpenShard, start: int, size: int) -> bytes:
    """
    Bytes of a shard, which stays open until they are read.
    """
    return _shard.pread_exact(shard.fd, start, size)


def _preadinto(fd: int, out: memoryview, offset: int) -> None:
    """
    Fill `out` from `fd` at `offset`.

    Raises:
        FormatError: The file ends first.
    """
    got = 0
    while got < len(out):
        n = os.preadv(fd, [out[got:]], offset + got)
        if not n:
            raise FormatError(f"Unexpected end of shard reading at offset {offset + got}.")
        got += n


def _write_fully(out: IO[bytes], piece: bytes) -> None:
    """
    Write all of `piece`: an unbuffered file or pipe may take only a part of it at a time.
    """
    if not isinstance(out, io.RawIOBase):
        out.write(piece)
        return
    view = memoryview(piece)
    while view:
        n = out.write(view)
        if n is None:
            raise BlockingIOError("The destination is non-blocking and cannot take more data now.")
        view = view[n:]


def _reopen(path: str, snapshot: int, verify_reads: bool) -> Store:
    return Store(path, snapshot=snapshot, verify_reads=verify_reads)


################################################################################
# Object reader
################################################################################


class ObjectReader(io.RawIOBase):
    """
    Seekable read-only file object over one stored object (see `Store.open`).

    Raw objects are read with `pread` at the requested position; compressed objects decode one
    frame at a time and keep only the current frame.
    """

    def __init__(
        self,
        shard: _shard.OpenShard,
        loc: _shard.Location,
        digest: Digest,
        table: _zstd.SeekTable | None,
    ) -> None:
        super().__init__()
        self._shard = shard  # keeps the descriptor open
        self._loc = loc
        self._digest = digest
        self._table = table
        self._pos = 0
        self._frame = -1
        self._frame_data = b""

    @property
    def digest(self) -> Digest:
        """
        The object's content digest.
        """
        return self._digest

    @property
    def size(self) -> int:
        """
        The object's original size in bytes.
        """
        return self._loc.size

    @override
    def readable(self) -> bool:
        return True

    @override
    def seekable(self) -> bool:
        return True

    @override
    def tell(self) -> int:
        if self.closed:
            raise ValueError("I/O operation on closed file.")
        return self._pos

    @override
    def seek(self, offset: int, whence: int = os.SEEK_SET, /) -> int:
        if self.closed:
            raise ValueError("I/O operation on closed file.")
        match whence:
            case os.SEEK_SET:
                pos = offset
            case os.SEEK_CUR:
                pos = self._pos + offset
            case os.SEEK_END:
                pos = self._loc.size + offset
            case _:
                raise ValueError(f"Invalid whence {whence}.")
        if pos < 0:
            raise ValueError(f"Negative seek position {pos}.")
        self._pos = pos
        return pos

    @override
    def readinto(self, buffer: Buffer, /) -> int:
        if self.closed:
            raise ValueError("I/O operation on closed file.")
        loc = self._loc
        with memoryview(buffer) as mv, mv.cast("B") as out:
            n = max(0, min(len(out), loc.size - self._pos))
            if loc.method == _zip.METHOD_STORED:
                _preadinto(self._shard.fd, out[:n], loc.data_offset + self._pos)
            else:
                self._fill_from_frames(out[:n])
        self._pos += n
        return n

    def _fill_from_frames(self, out: memoryview) -> None:
        table = self._table
        assert table is not None
        reader = _shard.entry_reader(self._shard.fd, self._loc)
        got = 0
        while got < len(out):
            pos = self._pos + got
            frame = pos // table.frame_size
            if frame != self._frame:
                (self._frame_data,) = _zstd.iter_frames(reader, table, frame, frame + 1)
                self._frame = frame
            skip = pos - frame * table.frame_size
            piece = memoryview(self._frame_data)[skip : skip + len(out) - got]
            out[got : got + len(piece)] = piece
            got += len(piece)

    @override
    def readall(self) -> bytes:
        out = bytearray(max(0, self._loc.size - self._pos))
        self.readinto(out)
        return bytes(out)


################################################################################
# Writer
################################################################################


def _chunks(source: Source) -> Iterator[bytes | memoryview]:
    """
    The content of a source in pieces of at most SOURCE_BLOCK bytes (one piece for in-memory
    data). A piece is valid only until the next one is requested.
    """
    if isinstance(source, os.PathLike):
        with Path(source).open("rb", buffering=0) as f:
            yield from _read_into(f)
    elif isinstance(source, Buffer):
        view = memoryview(source)
        if view.nbytes:  # an empty array of several dimensions cannot be cast to bytes
            yield view
    elif isinstance(source, (io.RawIOBase, io.BufferedIOBase)):
        yield from _read_into(source)
    elif hasattr(source, "read"):
        while data := source.read(SOURCE_BLOCK):
            yield data
    else:
        hint = " (wrap a path in pathlib.Path)" if isinstance(source, str) else ""
        raise TypeError(
            f"A source is bytes-like data, a binary file or a path{hint}; got "
            f"{type(source).__name__}."
        )


def _read_into(f: io.RawIOBase | io.BufferedIOBase) -> Iterator[memoryview]:
    """
    Read a file in pieces into one reused buffer.
    """
    buf = bytearray(SOURCE_BLOCK)
    with memoryview(buf) as mv:
        while True:
            n = f.readinto(mv)
            if n is None:
                raise BlockingIOError("The source is non-blocking and has no data ready.")
            if not n:
                return
            yield mv[:n]


class _Slot:
    """
    One open shard of the writer's batch.

    Attributes:
        writer: The shard being written.
        relpath: Its path relative to the store root.
    """

    def __init__(self, writer: _shard.ShardWriter, relpath: str) -> None:
        self.writer = writer
        self.relpath = relpath


@dataclass(frozen=True, slots=True)
class _Copy:
    """
    An entry of another store's shard, copied byte for byte (its digest is known, so content
    already stored is skipped without reading it).

    Attributes:
        shard: The source shard.
        loc: Where the entry is in it.
        digest: The entry's digest.
        crc: The entry's CRC-32 (read from the source's central directory only when copying).
    """

    shard: _shard.OpenShard
    loc: _shard.Location
    digest: bytes
    crc: Callable[[], int]


@dataclass(frozen=True, slots=True)
class _Sequential:
    """
    A file that can be read only until the item after it is requested (a member of a tar
    stream). A parallel `put_many` reads it before moving on: into memory if it is at most
    SOURCE_BLOCK bytes, otherwise into its shard on the calling thread.

    Attributes:
        file: The file, positioned at the member's first byte.
        size: The member's size in bytes.
    """

    file: BinaryIO
    size: int


# What the writer can store: a public source, or an item of an ingest source.
type _Content = Source | _Copy | _Sequential
type _Item = tuple[str | None, _Content, Mapping[str, MetaValue] | None]


@dataclass(frozen=True, slots=True)
class _Stored:
    """
    The outcome of writing one object's content.

    Attributes:
        digest: The content's digest.
        size: Original size in bytes.
        slot: The slot it was written to; None if the content was already stored.
    """

    digest: bytes
    size: int
    slot: int | None


class Writer:
    """
    Adds, replaces and deletes records; publishes them as one new snapshot. Not thread-safe.

    Changes are invisible to readers until `commit`. Used as a context manager, the writer
    commits on normal exit and discards everything since the last commit on an exception;
    either way it then releases the lock. There is at most one writer per store.
    """

    def __init__(
        self,
        store: Store,
        *,
        on_conflict: Literal["error", "replace", "skip"],
        compress: bool,
        compression_level: int,
        frame_size: int,
        shard_size: int,
        chunk_size: int,
        alignment: int,
        expected_bytes: int | None,
        max_open_shards: int,
        seed: int | None,
        commit_every: int | None,
        break_stale_lock: bool,
        message: str,
    ) -> None:
        if on_conflict not in ("error", "replace", "skip"):
            raise ValueError(
                f"on_conflict must be 'error', 'replace' or 'skip', got {on_conflict!r}."
            )
        _zip.check_alignment(alignment)
        _zstd.check_frame_size(frame_size)
        if shard_size < 1 or chunk_size < 1 or max_open_shards < 1:
            raise ValueError("shard_size, chunk_size and max_open_shards must be positive.")
        if commit_every is not None and commit_every < 1:
            raise ValueError(f"commit_every must be positive, got {commit_every}.")
        if expected_bytes is not None and expected_bytes < 0:
            raise ValueError(f"expected_bytes must be non-negative, got {expected_bytes}.")
        self._root = store._root
        self._store_id = store._store_id
        self._on_conflict = on_conflict
        self._compress = compress
        self._level = compression_level
        self._frame_size = frame_size
        self._shard_size = shard_size
        self._chunk_size = chunk_size
        self._alignment = alignment
        self._commit_every = commit_every
        self._message = message
        if expected_bytes is None:
            shards = DEFAULT_OPEN_SHARDS
        else:
            # A commit closes every open shard, so more shards than one commit can fill would all
            # end up small, and `optimize` would have to rewrite them.
            batch_bytes = min(expected_bytes, commit_every or expected_bytes)
            shards = math.ceil(batch_bytes / shard_size)
        self._open_shards = max(1, min(shards, max_open_shards))
        # NOTE: placement needs reproducibility, not unpredictability.
        self._rng = random.Random(seed if seed is not None else secrets.randbits(64))  # noqa: S311

        # Parallel `put_many`: one lock per slot number, held while an object is written into
        # that slot's shard, and one for the batch state the writing threads share.
        self._slot_locks = [threading.Lock() for _ in range(self._open_shards)]
        self._state_lock = threading.Lock()

        self._lock = _snapshot.acquire_lock(self._root, break_stale=break_stale_lock)
        self._closed = False
        try:
            self._base = View.load(self._root, self._store_id, None)
            _snapshot.check_writable(self._root, [self._base.manifest])
            self._start_batch()
        except BaseException:
            _snapshot.release_lock(self._root, self._lock)
            raise

    def _start_batch(self) -> None:
        """
        Reset the state of uncommitted changes, with a new batch id.
        """
        self._failed = True  # until the new batch is complete
        self._batch = _snapshot.new_batch_id()
        self._schema = list(self._base.manifest.schema)
        self._schema_changed = False
        self._slots: list[_Slot | None] = [None] * self._open_shards
        self._next_seq = 0
        self._finished: list[_index.ShardRecord] = []
        self._new: dict[bytes, tuple[int, int]] = {}  # digest -> (size, stored size)
        self._touched: set[bytes] = set()  # digests that may have lost or regained a record
        self._new_keys = 0
        self._unsaved_bytes = 0
        self._working = _catalog.WorkingCatalog(
            self._root / _snapshot.TMP / f"{self._batch}.sqlite", self._schema
        )
        self._failed = False

    @property
    def snapshot(self) -> int:
        """
        The snapshot this writer's changes are based on (the last one it committed).
        """
        return self._base.manifest.number

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, t: type[BaseException] | None, e: BaseException | None, tb: TracebackType | None
    ) -> None:
        if self._closed:
            return
        try:
            if t is None:
                self.commit()
        finally:
            self.close()

    def _require_open(self, *, repairing: bool = False, aborting: bool = False) -> None:
        if self._closed:
            raise ValueError("The writer is closed; start a new one with Store.writer().")
        if self._failed and not aborting:
            raise ValueError(
                "An earlier write failed, so the changes since the last commit are incomplete and "
                "cannot be committed. Discard them with abort(), or start a new writer."
            )
        if not repairing:
            self._base.check()

    @contextlib.contextmanager
    def _must_succeed(self) -> Generator[None]:
        """
        For steps that leave the uncommitted changes incomplete if they fail (a full disk, an
        interrupt): after a failure nothing can be committed until `abort`, also if the caller
        catches the exception and goes on.
        """
        try:
            yield
        except BaseException:
            self._failed = True
            raise

    ############################################################################
    # Records
    ############################################################################

    def _current(self, key: str) -> Record | None:
        """
        The record of `key` as it stands with the uncommitted changes.
        """
        pending = self._working.lookup(key)
        if pending is None:
            return self._base.catalogs.lookup(key)
        return pending or None

    def _meta(self, meta: Mapping[str, MetaValue] | None) -> dict[str, MetaValue]:
        columns = {c.name: c for c in self._schema}
        out: dict[str, MetaValue] = {}
        for name, value in (meta or {}).items():
            column = columns.get(name)
            if column is None:
                raise ValueError(
                    f"Unknown metadata column {name!r}; the schema has "
                    f"{sorted(columns) or 'no columns'}. Add it with add_column."
                )
            out[name] = _catalog.check_value(column, value)
        return out

    def _set_record(self, record: Record) -> None:
        new = (
            self._working.lookup(record.key) is None
            and self._base.catalogs.lookup(record.key) is None
        )
        with self._must_succeed():
            self._working.put(record)
        self._new_keys += new

    def put(
        self,
        source: Source,
        *,
        key: str | None = None,
        meta: Mapping[str, MetaValue] | None = None,
        compress: bool | None = None,
    ) -> Digest:
        """
        Store one object and its record.

        If the key exists with the same content, only the metadata given (if any) replaces
        the record's metadata. If it exists with different content, the writer's
        `on_conflict` decides.

        Args:
            source: Bytes-like data, a readable binary file, or a path (`os.PathLike`). Read
                once, in pieces, so objects larger than memory are fine.
            key: The record's key; the hex digest by default.
            meta: Values of schema columns; columns not given are NULL, and so is a float NaN
                (SQLite has none).
            compress: Overrides the writer's `compress` for this object.

        Returns:
            The object's digest.

        Raises:
            ValueError: The key exists with different content and on_conflict is "error"; or
                the key or metadata is invalid.
        """
        self._require_open()
        return self._put_one(source, key, meta, compress)

    def _put_one(
        self,
        source: _Content,
        key: str | None,
        meta: Mapping[str, MetaValue] | None,
        compress: bool | None = None,
    ) -> Digest:
        if key is not None:
            _catalog.check_key(key)
            existing = self._current(key)
            if existing is not None and self._on_conflict == "skip":
                return Digest(existing.digest)
        values = self._meta(meta)
        stored = self._store_object(
            self._rng.randrange(self._open_shards),
            source,
            self._compress if compress is None else compress,
        )
        digest = self._record(stored, key, meta, values)
        self._after_put(stored.slot)
        return digest

    def _record(
        self,
        stored: _Stored,
        key: str | None,
        meta: Mapping[str, MetaValue] | None,
        values: dict[str, MetaValue],
        *,
        parallel: bool = False,
    ) -> Digest:
        """
        Set the record of an object just stored, as `put` describes (on the calling thread).

        If the put does not happen, a parallel one leaves the object in its shard, where commit
        lists it as deleted: another item in flight may have the same content and rely on it.
        """
        digest, size = stored.digest, stored.size
        if key is None:
            key = digest.hex()
        existing = self._current(key)
        if existing is not None and existing.digest == digest:
            # A record of the base snapshot lacks the columns added since.
            if meta is not None and values != {k: existing.meta.get(k) for k in values}:
                with self._must_succeed():
                    self._working.put(Record(key, digest, size, {**existing.meta, **values}))
            return Digest(digest)
        if existing is not None:
            # NOTE: in a parallel `put_many` an earlier item can take the key while this one
            # is being written, so "skip" is checked again here.
            if self._on_conflict == "skip":
                if not parallel:
                    self._undo_store(stored)
                return Digest(existing.digest)
            if self._on_conflict == "error":
                if not parallel:
                    self._undo_store(stored)
                raise ValueError(
                    f"Key {key!r} exists with different content. Pass on_conflict='replace' to "
                    f"Store.writer to replace it, or delete it first."
                )
            self._touched.add(existing.digest)
        self._set_record(Record(key, digest, size, values))
        return Digest(digest)

    def _store_object(self, number: int, source: _Content, compress: bool) -> _Stored:
        """
        Write an object into open shard `number` unless its content is already stored. Safe to
        run in several threads at once.
        """
        if isinstance(source, _Copy):
            # The digest is known: skip stored content without reading it.
            with self._state_lock:
                if source.digest in self._new:
                    return _Stored(source.digest, source.loc.size, None)
                if self._base.find(source.digest) is not None:
                    self._touched.add(source.digest)
                    return _Stored(source.digest, source.loc.size, None)
        with self._slot_locks[number]:
            with self._state_lock:
                slot = self._slots[number]
                if slot is None:
                    slot = self._new_slot(number)
            try:
                if isinstance(source, _Copy):
                    entry = slot.writer.copy(
                        source.shard.fd, source.loc, digest=source.digest, crc=source.crc()
                    )
                else:
                    file = source.file if isinstance(source, _Sequential) else source
                    entry = slot.writer.add(_chunks(file), compress=compress)
            except _shard.DuplicateError as e:
                with self._state_lock:
                    size, _ = self._new[e.digest]
                return _Stored(e.digest, size, None)
            digest = entry.digest
            # The entry is still the last of its shard while the slot's lock is held, so a
            # duplicate can be rolled back; the first thread to claim a digest keeps it.
            with self._state_lock:
                if digest in self._new:
                    slot.writer.rollback()
                    return _Stored(digest, entry.size, None)
                if self._base.find(digest) is not None:
                    slot.writer.rollback()
                    self._touched.add(digest)  # possibly a deleted object, referenced again
                    return _Stored(digest, entry.size, None)
                self._new[digest] = (entry.size, entry.stored_size)
                self._unsaved_bytes += entry.size
            return _Stored(digest, entry.size, number)

    def _new_slot(self, number: int) -> _Slot:
        directory = self._root / "shards" / self._batch
        directory.mkdir(exist_ok=True)
        relpath = f"shards/{self._batch}/{self._next_seq:06d}.zip"
        self._next_seq += 1
        writer = _shard.ShardWriter(
            self._root / relpath,
            alignment=self._alignment,
            frame_size=self._frame_size,
            level=self._level,
        )
        slot = _Slot(writer, relpath)
        self._slots[number] = slot
        return slot

    def _undo_store(self, stored: _Stored) -> None:
        """
        Remove an object stored for a sequential put that did not happen. It is still the last entry
        of its open shard.
        """
        if stored.slot is None:
            return
        slot = self._slots[stored.slot]
        assert slot is not None
        slot.writer.rollback()
        size, _ = self._new.pop(stored.digest)
        self._unsaved_bytes -= size

    def _after_put(self, slot: int | None, *, may_commit: bool = True) -> None:
        """
        Close the shard if it is full, and commit if `commit_every` bytes are waiting.
        """
        _snapshot.fault("object-written")
        if slot is not None:
            with self._slot_locks[slot]:
                open_slot = self._slots[slot]
                if open_slot is not None and open_slot.writer.size >= self._shard_size:
                    self._finish_slot(slot)
        if may_commit and self._commit_due():
            self.commit()

    def _commit_due(self) -> bool:
        return self._commit_every is not None and self._unsaved_bytes >= self._commit_every

    def _finish_slot(self, number: int) -> None:
        slot = self._slots[number]
        assert slot is not None
        with self._state_lock:
            self._slots[number] = None
        if not slot.writer.entries:
            slot.writer.abort()
            return
        # The records of its objects are set already, so without the shard they cannot be committed.
        with self._must_succeed():
            try:
                file_size = slot.writer.finish()
            except BaseException:
                slot.writer.abort()
                raise
        self._finished.append(
            _index.ShardRecord.from_entries(slot.relpath, file_size, slot.writer.entries)
        )

    def put_many(
        self,
        items: Iterable[tuple[str | None, Source, Mapping[str, MetaValue] | None]],
        *,
        skip_existing_keys: bool = False,
        threads: int = 1,
    ) -> int:
        """
        `put` each (key, source, meta).

        With `threads` above 1, that many threads hash, compress and write objects at once
        (hashing, CRC-32, zstd and file I/O release the GIL), at most `2 * threads` objects at
        a time. Each open shard takes one object at a time, so at most as many threads as the
        writer has open shards are used (see `expected_bytes` in `Store.writer`; 16 by default).

        Threads pay off for large objects: try 2 to 4 if objects are about 1 MiB or larger, and
        more if they are much larger. Keep 1 for small objects. Around 100 KB, handing each
        object to a thread can cost more than the thread saves, and the call gets slower
        (measured on a local SSD: about 40% slower with 8 threads than with 1).

        Records are still set in input order on the calling thread, so key conflicts
        resolve exactly as with sequential puts. Which open shard receives an object still
        depends only on the writer's seed and the input order, except for content repeated
        within a few items (two copies in flight at once: either may be kept). The order of
        objects inside a shard, and so where a shard fills up, can vary between runs. An
        object written for a put that then did not happen (a key conflict, or an error that
        stops the call) stays in its shard without a record: it is never visible and
        `optimize` reclaims its space.

        Args:
            items: The objects. With `threads` above 1, a source is read up to `2 * threads` items
                after it was given, so do not reuse or change its buffer meanwhile.
            skip_existing_keys: Skip keys that already exist without reading their source,
                which makes re-running an interrupted ingest cheap.
            threads: Threads that write objects; 1 writes them one after another on the
                calling thread.

        Returns:
            The number of items put (not skipped).

        Raises:
            ValueError: As `put`; or `threads` is less than 1.
        """
        return self._put_items(items, skip_existing_keys=skip_existing_keys, threads=threads)

    def ingest(
        self, source: IngestSource, *, skip_existing_keys: bool = True, threads: int = 1
    ) -> int:
        """
        Store every object of an ingest source (a directory, a list of files, tar files or
        another store), with the keys and metadata the source gives.

        Keys that already exist are skipped by default without reading their content, so an
        interrupted ingest (with `commit_every` set) is resumed by running it again.

        Warning:
            If the source is sorted, for example by class, shuffled streams are skewed: a chunk
            holds objects that were written around the same time. Run
            `optimize(reshuffle=True)` when everything is in. `IngestSource.directory` yields
            files in sorted order.

        Args:
            source: Built with one of `IngestSource`'s constructors.
            skip_existing_keys: As in `put_many`; on by default here.
            threads: As in `put_many`. A tar file is read on the calling thread (one member
                after another); hashing, compressing and writing its members use the threads.

        Returns:
            The number of records put (not skipped).

        Raises:
            ValueError: As `put`, or the source does not fit the store (see `IngestSource`).
        """
        self._require_open()
        return self._put_items(
            source._items(self._schema), skip_existing_keys=skip_existing_keys, threads=threads
        )

    def _put_items(self, items: Iterable[_Item], *, skip_existing_keys: bool, threads: int) -> int:
        if threads < 1:
            raise ValueError(f"threads must be at least 1, got {threads}.")
        # NOTE: an object is written while its shard's lock is held, so more threads than open
        # shards cannot run at once (measured: with one open shard, threads only add overhead).
        threads = min(threads, self._open_shards)
        if threads == 1:
            self._require_open()
            count = 0
            for key, source, meta in items:
                if skip_existing_keys and key is not None and self._current(key) is not None:
                    continue
                self._put_one(source, key, meta)
                count += 1
            return count
        return self._put_parallel(items, skip_existing_keys=skip_existing_keys, threads=threads)

    def _put_parallel(
        self, items: Iterable[_Item], *, skip_existing_keys: bool, threads: int
    ) -> int:
        self._require_open()
        type Pending = tuple[
            Future[_Stored], str | None, Mapping[str, MetaValue] | None, dict[str, MetaValue]
        ]
        pending: deque[Pending] = deque()
        in_flight: Counter[str] = Counter()  # keys submitted but not yet recorded
        count = 0
        recording = False

        def record_next() -> None:
            nonlocal recording
            future, key, meta, values = pending.popleft()
            if key is not None:
                in_flight[key] -= 1
                if not in_flight[key]:
                    del in_flight[key]  # or every key of the call would stay in memory
            recording = True
            stored = future.result()
            self._record(stored, key, meta, values, parallel=True)
            # NOTE: never commit with objects in flight: their shards would be finished under
            # them. Commits wait until everything submitted is recorded.
            self._after_put(stored.slot, may_commit=False)
            recording = False

        def record_all() -> None:
            while pending:
                record_next()

        with ThreadPoolExecutor(threads, thread_name_prefix="blobhoard-put") as pool:
            try:
                for key, source, meta in items:
                    taken = False
                    if key is not None:
                        _catalog.check_key(key)
                        if len(key) == DIGEST_KEY_LENGTH and any(p[1] is None for p in pending):
                            # The digest of an item in flight without a key may become this key.
                            record_all()
                        # An earlier item of this call with the same key always ends with a
                        # record, so the key counts as taken before that is set.
                        taken = key in in_flight or self._current(key) is not None
                    if taken and skip_existing_keys:
                        continue
                    count += 1
                    if taken and self._on_conflict == "skip":
                        continue
                    if key is not None:
                        in_flight[key] += 1
                    values = self._meta(meta)
                    number = self._rng.randrange(self._open_shards)
                    future = self._submit(pool, number, source)
                    pending.append((future, key, meta, values))
                    if len(pending) >= 2 * threads:
                        record_next()
                    if self._commit_due():
                        record_all()
                        self.commit()
                record_all()
            except BaseException:
                # An item that could not be submitted (a bad key, metadata or iterator) stops
                # the call where a sequential one would stop: the items before it keep their
                # records. After a failed put, the items behind it get none.
                if not recording:
                    record_all()
                raise
        return count

    def _submit(self, pool: ThreadPoolExecutor, number: int, source: _Content) -> Future[_Stored]:
        """
        Start storing an object on the pool. A sequential source is read before returning (the
        next item invalidates it): into memory if it is small, else into its shard on the
        calling thread, giving a completed future.
        """
        if not isinstance(source, _Sequential):
            return pool.submit(self._store_object, number, source, self._compress)
        if source.size <= SOURCE_BLOCK:
            return pool.submit(self._store_object, number, source.file.read(), self._compress)
        future: Future[_Stored] = Future()
        try:
            future.set_result(self._store_object(number, source, self._compress))
        except Exception as e:  # noqa: BLE001 - raised in input order, by record_next
            future.set_exception(e)
        return future

    def update_meta(self, key: str, meta: Mapping[str, MetaValue]) -> None:
        """
        Set some metadata columns of an existing record; the others keep their values.

        Raises:
            KeyError: The key does not exist.
        """
        self._require_open()
        record = self._current(key)
        if record is None:
            raise KeyError(key)
        values = self._meta(meta)
        with self._must_succeed():
            self._working.put(Record(key, record.digest, record.size, {**record.meta, **values}))

    def add_column(self, name: str, type_: ColumnType, *, indexed: bool = False) -> None:
        """
        Add a nullable metadata column; existing records have NULL in it.

        Raises:
            ValueError: The name is invalid or taken, or the type is not int, float, str or
                bytes.
        """
        self._require_open()
        column = _column(name, type_, indexed=indexed)
        if any(c.name == name for c in self._schema):
            raise ValueError(f"Column {name!r} already exists.")
        with self._must_succeed():
            self._working.add_column(column)
        self._schema.append(column)
        self._schema_changed = True

    def delete(self, key: str) -> None:
        """
        Remove a record. The content is removed when no other key refers to it. Its space is freed
        later, by `optimize` and then `gc`.

        Raises:
            KeyError: The key does not exist.
        """
        self._require_open()
        record = self._current(key)
        if record is None:
            raise KeyError(key)
        in_base = self._base.catalogs.lookup(key) is not None
        with self._must_succeed():
            self._working.delete(key, in_base=in_base)
        if not in_base:
            self._new_keys -= 1
        self._touched.add(record.digest)

    ############################################################################
    # Commit
    ############################################################################

    def _referenced(self, digest: bytes) -> bool:
        """
        Whether some record references `digest` once the uncommitted changes apply.
        """
        if self._working.keys_for(digest):
            return True
        return any(
            self._working.lookup(record.key) is None
            for record in self._base.catalogs.records_for(digest)
        )

    def commit(self, message: str | None = None) -> int:
        """
        Publish everything written so far as a new snapshot.

        Commits also merge index and catalog files when several of similar size have
        accumulated, so their number stays logarithmic in the size of the store. Every commit
        writes and syncs several files, so many tiny commits are slow.

        Returns:
            The new snapshot's number, or the current one if there was nothing to commit.

        Raises:
            ConcurrentCommitError: Another writer published first (possible only if the lock
                was broken). Nothing is lost from the store, but this writer's changes are not
                published and the writer is closed.
        """
        # NOTE: a writer on a damaged snapshot can make no changes, so it must still be able to
        # "commit" nothing when it leaves a with block.
        self._require_open(repairing=True)
        with self._must_succeed():
            return self._commit(message)

    def _commit(self, message: str | None) -> int:
        root = self._root
        base = self._base.manifest
        _snapshot.fault("commit-start")
        for number in range(len(self._slots)):
            if self._slots[number] is not None:
                self._finish_slot(number)
        if not (self._finished or self._working.changed or self._schema_changed):
            return base.number
        self._base.check()
        if self._finished:
            _snapshot.fsync_dir(root / "shards" / self._batch)
            _snapshot.fsync_dir(root / "shards")
        _snapshot.fault("shards-written")

        created: list[str] = []  # files written for this commit; some may be merged away
        indexes, deleted, deleted_path, stored_delta = self._commit_indexes(created)
        catalogs, deleted_keys = self._commit_catalogs(created)
        manifest = Manifest(
            store_id=self._store_id,
            number=base.number + 1,
            parent=base.number,
            created=_snapshot.utc_now(),
            indexes=tuple(path for path, _ in indexes),
            deleted=deleted_path,
            catalogs=tuple(catalogs),
            catalog_sha256=self._catalog_checksums(catalogs),
            schema=tuple(self._schema),
            stats=Stats(
                objects=sum(len(index) for _, index in indexes) - len(deleted),
                records=base.stats.records + self._new_keys - deleted_keys,
                stored_bytes=base.stats.stored_bytes + stored_delta,
            ),
            message=self._message if message is None else message,
        )
        self._publish(manifest)
        # Files merged away before publication were never part of a snapshot.
        used = {*manifest.indexes, *manifest.catalogs}
        _snapshot.remove_quietly([root / path for path in created if path not in used])
        self._start_batch()
        return manifest.number

    def _commit_indexes(
        self, created: list[str]
    ) -> tuple[list[tuple[str, _index.Index]], np.ndarray, str | None, int]:
        """
        Write the commit's index file and deletion list, merging index files as the policy
        says.

        Returns:
            The index files, the deletion list's digests and path, and the change in stored
            bytes of live objects.
        """
        root = self._root
        base = self._base.manifest
        indexes = list(zip(base.indexes, self._base.indexes, strict=True))
        if self._finished:
            relpath = f"index/{self._batch}.idx"
            _index.write_index(root / relpath, self._finished, chunk_size=self._chunk_size)
            created.append(relpath)
            indexes.append((relpath, _index.Index(root / relpath)))
        _snapshot.fault("index-written")

        deleted_set, stored_delta = self._deletions()
        deleted = np.frombuffer(b"".join(sorted(deleted_set)), dtype="V32")
        indexes, deleted = _maintain.merge_indexes_if_due(root, indexes, deleted)
        created += [path for path, _ in indexes if path not in base.indexes]
        _snapshot.fault("indexes-merged")
        deleted_path = base.deleted
        if deleted.tobytes() != self._base.deleted.tobytes():
            deleted_path = None
            if len(deleted):
                deleted_path = f"index/{self._batch}.del"
                _index.write_deletions(root / deleted_path, deleted.tolist())
        _snapshot.fsync_dir(root / "index")
        _snapshot.fault("deletions-written")
        return indexes, deleted, deleted_path, stored_delta

    def _commit_catalogs(self, created: list[str]) -> tuple[list[str], int]:
        """
        Publish the working catalog and merge catalog files as the policy says.

        Returns:
            The catalog files and the number of keys this commit deleted.
        """
        root = self._root
        base = self._base.manifest
        catalogs = list(base.catalogs)
        _, deleted_keys = self._working.counts()
        if self._working.changed or self._schema_changed:
            relpath = f"catalog/{self._batch}.sqlite"
            self._working.publish(root / relpath)
            created.append(relpath)
            catalogs = _maintain.merge_catalogs_if_due(root, [*catalogs, relpath], self._schema)
            created += [path for path in catalogs if path not in base.catalogs]
            _snapshot.fsync_dir(root / "catalog")
        else:
            self._working.discard()
        _snapshot.fault("catalog-written")
        return catalogs, deleted_keys

    def _catalog_checksums(self, catalogs: Sequence[str]) -> tuple[str, ...]:
        """
        The checksum of each catalog file: those of the base snapshot are known, new files are
        read (just written, so from memory).
        """
        base = self._base.manifest
        known = dict(zip(base.catalogs, base.catalog_sha256, strict=True))
        return tuple(known.get(p) or _catalog.checksum(self._root / p) for p in catalogs)

    def _publish(self, manifest: Manifest) -> None:
        """
        Publish `manifest` and make it the base of further changes.
        """
        # NOTE: from here on the shards may belong to a published snapshot, whatever fails (also
        # after the manifest is linked), so closing the writer must not delete them. If the
        # manifest was not published they are garbage, which `gc` removes.
        self._finished = []
        try:
            _snapshot.publish(self._root, manifest)
            _snapshot.fault("committed")
            self._base = View(self._root, manifest)
        except BaseException:
            self._closed = True
            _snapshot.release_lock(self._root, self._lock)
            self._working.discard()
            raise

    def _restart(self) -> None:
        """
        Start a new batch after publishing a snapshot that was not built from this batch.
        """
        self._discard()
        self._start_batch()

    def _deletions(self) -> tuple[set[bytes], int]:
        """
        The deletion list of the new snapshot, and the change in stored bytes of live objects.

        Only digests whose references changed (touched or new) can change state; every other
        digest keeps its state from the base snapshot.
        """
        deleted = {bytes(d) for d in self._base.deleted.tolist()}
        delta = sum(stored for _, stored in self._new.values())
        for digest in self._touched | set(self._new):
            referenced = self._referenced(digest)
            was_deleted = digest in deleted
            if referenced and was_deleted:
                deleted.discard(digest)
                delta += self._stored_size(digest)
            elif not referenced and not was_deleted:
                deleted.add(digest)
                delta -= self._stored_size(digest)
        return deleted, delta

    def _stored_size(self, digest: bytes) -> int:
        if digest in self._new:
            return self._new[digest][1]
        found = self._base.find(digest)
        assert found is not None
        return found[1].stored_size

    ############################################################################
    # Maintenance
    ############################################################################

    def optimize(self, *, reshuffle: bool = False, min_dead_fraction: float = 0.10) -> int:
        """
        Commit, then publish the fastest layout for reading: one index file without deleted
        objects and one catalog file. Recommended after any large ingest.

        Shards are rewritten only where it pays: those with at least `min_dead_fraction` of
        their bytes dead (deleted objects), and shards whose live data would fill less than
        half of `shard_size`, which are combined. Objects are copied as stored, without
        decompressing them. Dead space in other shards stays until a later `optimize` rewrites
        them; deleted objects are never visible.

        Args:
            reshuffle: Rewrite every shard so that all objects are in one random order (a full read
                and write of the data). Use it when the data arrived in a systematic order, for
                example sorted by class, even if it was a single ingest.
            min_dead_fraction: The share of dead bytes, in (0, 1], from which a shard is
                rewritten. Higher values rewrite less and leave more dead space.

        Returns:
            The new snapshot's number, or the current one if the store was already optimized.
        """
        self._require_open()
        if not 0 < min_dead_fraction <= 1:
            raise ValueError(f"min_dead_fraction must be in (0, 1], got {min_dead_fraction}.")
        self.commit()
        base = self._base
        result = _maintain.optimize(
            self._root,
            base,
            shard_size=self._shard_size,
            chunk_size=self._chunk_size,
            alignment=self._alignment,
            min_dead_fraction=min_dead_fraction,
            reshuffle=reshuffle,
            rng=self._rng,
        )
        if result is None:
            return base.manifest.number
        indexes, catalogs = result
        manifest = replace(
            base.manifest,
            number=base.manifest.number + 1,
            parent=base.manifest.number,
            created=_snapshot.utc_now(),
            indexes=tuple(indexes),
            deleted=None,
            catalogs=tuple(catalogs),
            catalog_sha256=self._catalog_checksums(catalogs),
            message="reshuffle" if reshuffle else "optimize",
        )
        self._publish(manifest)
        self._restart()
        return manifest.number

    def gc(self, *, keep_snapshots: int = 2, keep_for_seconds: float = 86400.0) -> GcReport:
        """
        Delete snapshots beyond the retention policy, then every file no remaining snapshot
        uses (shards replaced by `optimize`, files of crashed writers, merged-away index and
        catalog files).

        A snapshot is kept if it is among the newest `keep_snapshots` *or* was still the newest
        less than `keep_for_seconds` ago, so readers that opened it recently keep working,
        however old it is. Space freed by `optimize` is therefore reclaimed only by a `gc` that
        runs at least that much later. A reader whose snapshot was removed gets
        `SnapshotExpiredError` and can reopen the store. Do not run `gc` while a job that must see
        one fixed snapshot for longer than that is reading.

        Raises:
            FormatError: A retained snapshot cannot be read, or a newer version of blobhoard wrote
                a snapshot; nothing was deleted.
        """
        self._require_open()
        if keep_snapshots < 1 or not keep_for_seconds >= 0:  # also refuses NaN
            raise ValueError("keep_snapshots must be at least 1 and keep_for_seconds non-negative.")
        result = _maintain.gc(
            self._root,
            self._store_id,
            keep_snapshots=keep_snapshots,
            keep_for_seconds=keep_for_seconds,
            protect=[self._root / "shards" / self._batch, self._working.path],
        )
        return GcReport(result.snapshots_removed, result.files_removed, result.bytes_freed)

    def repair(self) -> int:
        """
        Rebuild what can be derived again and publish it: damaged index files (from the central
        directories of their shards), the deletion list (from the catalogs) and the counts in
        the manifest. Uncommitted changes are committed first.

        Run `Store.verify` afterwards: problems repair cannot fix remain, such as lost shards or
        damaged catalog files (keys exist only in catalog files).

        Returns:
            The new snapshot's number, or the current one if nothing needed repair.

        Raises:
            FormatError: A catalog file is damaged, so live objects cannot be told from dead
                ones.
        """
        self._require_open(repairing=True)
        if not self._base.damaged:
            self.commit()
        base = self._base
        plan = _verify.plan_repair(base, chunk_size=self._chunk_size)
        if plan is None:
            return base.manifest.number
        deleted_path = None
        if len(plan.deleted):
            deleted_path = f"index/{_snapshot.new_batch_id()}.del"
            _index.write_deletions(self._root / deleted_path, plan.deleted.tolist())
        _snapshot.fsync_dir(self._root / "index")
        manifest = replace(
            base.manifest,
            number=base.manifest.number + 1,
            parent=base.manifest.number,
            created=_snapshot.utc_now(),
            indexes=tuple(plan.indexes),
            deleted=deleted_path,
            stats=plan.stats,
            message="repair",
        )
        self._publish(manifest)
        self._restart()
        return manifest.number

    def abort(self) -> None:
        """
        Discard everything since the last commit (the writer stays open). Also makes the writer
        usable again after a write failed, for example because the disk was full.
        """
        self._require_open(aborting=True)
        self._discard()
        self._start_batch()

    def _discard(self) -> None:
        for slot in self._slots:
            if slot is not None:
                slot.writer.abort()
        _snapshot.remove_quietly([self._root / r.path for r in self._finished])
        with_dir = self._root / "shards" / self._batch
        if with_dir.is_dir() and not any(with_dir.iterdir()):
            with_dir.rmdir()
        self._working.discard()

    def close(self) -> None:
        """
        Discard uncommitted changes and release the lock.
        """
        if self._closed:
            return
        self._closed = True
        try:
            self._discard()
        finally:
            _snapshot.release_lock(self._root, self._lock)
