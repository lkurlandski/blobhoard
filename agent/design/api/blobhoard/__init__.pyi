"""Proposed public API of blobhoard (design draft, not implemented).

A store holds large binary objects in a few big ZIP shards on a shared filesystem. Objects are
identified by the SHA-256 of their content (``Digest``) and found by user keys (``str``)
recorded in a catalog together with typed metadata columns.

Quick tour::

    import blobhoard

    # Create a store and ingest a batch.
    store = blobhoard.create("/lustre/proj/hoard", schema={"label": int, "source": str})
    with store.writer() as w:
        for path in sorted(Path("/data/raw").rglob("*.bin")):
            w.put(path, key=str(path.relative_to("/data/raw")), meta={"label": 0, "source": "raw"})
    # Leaving the block commits snapshot 2 atomically; readers see all of it or none.

    # Read.
    store = blobhoard.open("/lustre/proj/hoard")
    data = store.get("a/b/c.bin")  # whole object as bytes
    header = store.read("a/b/c.bin", 0, 4096)  # byte range, also inside compressed objects
    store.copy_to("ckpt/step-1000.pt", "/tmp/step-1000.pt")  # stream a 40 GB object to disk
    with store.open("video/0001.mp4") as f:  # seekable file object
        f.seek(1 << 30)
        chunk = f.read(1 << 20)

    # Select once, save, stream many times.
    sel = store.select("label = ? AND size > ?", (3, 1 << 20))
    parts = sel.split({"train": 0.9, "val": 0.1}, seed=0)
    parts["train"].save("/lustre/proj/train.sel", columns=["label"])
    train = blobhoard.Selection.load(store, "/lustre/proj/train.sel")
    for item in store.stream(train, seed=0, epoch=0):
        consume(item.columns["label"], item.read())
"""

import os
from collections.abc import Buffer
from collections.abc import Callable
from collections.abc import Iterable
from collections.abc import Iterator
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from types import TracebackType
from typing import IO
from typing import BinaryIO
from typing import Literal
from typing import Self
from typing import TypedDict
from typing import override

__version__: str

type MetaValue = int | float | str | bytes | None
"""A value of a user metadata column."""

type ColumnType = type[int] | type[float] | type[str] | type[bytes]
"""Python types allowed in a schema; they map to SQLite INTEGER, REAL, TEXT and BLOB."""

type Source = Buffer | BinaryIO | os.PathLike[str]
"""What ``Writer.put`` accepts: bytes-like data, a readable binary file, or a path."""

# ----------------------------------------------------------------------------------------------
# Identity
# ----------------------------------------------------------------------------------------------

class Digest:
    """SHA-256 digest of an object's original content: the identity of the content.

    Methods that take a ``Ref`` interpret a ``str`` as a user key and a ``Digest`` as content
    identity, so there is never any doubt about which one is meant.

    >>> d = Digest.from_hex("9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08")
    >>> d.hex()[:8]
    '9f86d081'
    """

    def __init__(self, raw: bytes, /) -> None:
        """Wrap 32 raw digest bytes. Raises ``ValueError`` for any other length."""
    @classmethod
    def from_hex(cls, text: str, /) -> Self: ...
    @classmethod
    def of(cls, data: Buffer, /) -> Self:
        """Compute the digest of in-memory data."""
    def hex(self) -> str: ...
    def __bytes__(self) -> bytes: ...
    @override
    def __eq__(self, other: object, /) -> bool: ...
    def __lt__(self, other: Self, /) -> bool: ...
    @override
    def __hash__(self) -> int: ...

type Ref = str | Digest
"""A user key (``str``) or a content digest (``Digest``)."""

@dataclass(frozen=True, slots=True)
class ObjectInfo:
    """Location and size of one stored object, plus the record when looked up by key."""

    digest: Digest
    size: int
    """Original size in bytes."""
    stored_size: int
    """Bytes occupied in the shard (after compression, without headers)."""
    compressed: bool
    key: str | None
    """The key used for the lookup; ``None`` when looked up by digest."""
    meta: Mapping[str, MetaValue] | None
    """The record's metadata columns; ``None`` when looked up by digest."""

# ----------------------------------------------------------------------------------------------
# Opening and creating
# ----------------------------------------------------------------------------------------------

def create(
    path: str | os.PathLike[str],
    *,
    schema: Mapping[str, ColumnType] | None = None,
    indexed: Sequence[str] = (),
) -> Store:
    """Create an empty store at ``path`` (which must not exist) and open it.

    ``schema`` declares typed, nullable metadata columns. ``indexed`` names columns that get
    an SQL index, which speeds up ``select`` filters on them.

    Raises ``FileExistsError`` if ``path`` exists.
    """

def open(  # noqa: A001 - mirrors builtins.open on purpose, as tarfile.open and zipfile do
    path: str | os.PathLike[str],
    *,
    snapshot: int | None = None,
    verify_reads: bool = False,
) -> Store:
    """Open a store for reading at its newest snapshot, or at ``snapshot``.

    Opening costs a handful of metadata operations whatever the store's size: the descriptor,
    one listing of ``snapshots/``, the manifest and its index files. Shards are opened lazily.

    With ``verify_reads=True`` every whole-object read also checks the SHA-256.

    The returned ``Store`` may be created before ``fork``; each process reopens its own file
    handles on first use. It pickles by path and snapshot number.
    """

# ----------------------------------------------------------------------------------------------
# Store (read side)
# ----------------------------------------------------------------------------------------------

class Store:
    """A read-only view of one snapshot of a store. Thread-safe."""

    @property
    def path(self) -> str: ...
    @property
    def store_id(self) -> str: ...
    @property
    def snapshot(self) -> int:
        """The snapshot this view reads. It does not change until ``refresh``."""
    @property
    def schema(self) -> Mapping[str, ColumnType]: ...
    def refresh(self) -> bool:
        """Move to the newest snapshot. Returns ``True`` if it changed."""
    def snapshots(self) -> list[SnapshotInfo]:
        """All retained snapshots, oldest first."""

    # Lookup ---------------------------------------------------------------------------------

    def __len__(self) -> int:
        """Number of records (keys)."""
    def __contains__(self, ref: object, /) -> bool: ...
    def stat(self, ref: Ref, /) -> ObjectInfo:
        """Size, location and metadata. Raises ``KeyError`` if absent."""
    def meta(self, key: str, /) -> Mapping[str, MetaValue]: ...
    def keys(self, digest: Digest, /) -> list[str]:
        """All keys whose content is ``digest`` (more than one after deduplication)."""
    def records(
        self,
        where: str | None = None,
        params: Sequence[MetaValue] | Mapping[str, MetaValue] = (),
        *,
        prefix: str | None = None,
    ) -> Iterator[RecordInfo]:
        """List records in key order, streaming; ``where`` is tested per record (not per object
        as in ``select``), and ``prefix`` reads only that range of keys.
        """

    # Reading --------------------------------------------------------------------------------

    def get(self, ref: Ref, /) -> bytes:
        """The whole object. One ``pread`` for uncompressed objects.

        Holds the object in memory: for objects that may not fit, use ``open`` or ``copy_to``.
        """
    def read(self, ref: Ref, offset: int, size: int, /) -> bytes:
        """Bytes ``[offset, offset + size)`` of the object, clipped to its end.

        For compressed objects only the zstd frames that overlap the range are read and
        decompressed (frames are 2 MiB by default).
        """
    def get_many(
        self,
        refs: Iterable[Ref],
        /,
        *,
        offset: int = 0,
        size: int | None = None,
        prefetch_bytes: int = 64 << 20,
    ) -> Iterator[bytes]:
        """The objects of ``refs`` (or bytes ``[offset, offset + size)`` of each), in order.

        Upcoming objects are looked up ahead and announced to the kernel, about
        ``prefetch_bytes`` in all, so that it fetches them in parallel; 0 turns this off. One
        object at a time is held in memory, and ``refs`` is consumed lazily. Raises ``KeyError``
        for a missing ref, no later than when its turn comes.
        """
    def readinto(self, ref: Ref, buffer: Buffer, /, offset: int = 0) -> int:
        """Read into a caller-provided writable buffer (for example a pinned tensor)."""
    def view(self, ref: Ref, /) -> memoryview:
        """Zero-copy read-only view of an uncompressed object, backed by ``mmap``.

        Raises ``ValueError`` for compressed objects. With the default 4 KiB alignment the view
        starts on a page boundary, so ``numpy.frombuffer`` works with any dtype.
        The view keeps the shard mapped until it is released.
        """
    def open(self, ref: Ref, /) -> ObjectReader:
        """A seekable, read-only binary file object for the object. Memory use is bounded by
        one zstd frame regardless of object size."""
    def copy_to(self, ref: Ref, dest: str | os.PathLike[str] | IO[bytes], /) -> int:
        """Stream the object to a path or writable file. Returns the number of bytes."""

    # Selection and streaming ----------------------------------------------------------------

    def select(
        self,
        where: str | None = None,
        params: Sequence[MetaValue] | Mapping[str, MetaValue] = (),
        *,
        keys: Iterable[str] | None = None,
    ) -> Selection:
        """Select objects by an SQL ``WHERE`` fragment over ``key``, ``size`` and the schema
        columns, and/or by an explicit list of keys. An object is selected if any of its
        records matches (a selection holds objects, not records).

        >>> sel = store.select("source = :src AND size < :max", {"src": "web", "max": 1 << 30})

        Parameters are always bound, never interpolated, and must be int, float, str or None.
        The catalog is opened read-only, so a fragment cannot modify the store.
        """
    def all(self) -> Selection:
        """Every object of the snapshot (no catalog query; streams without materializing
        rows)."""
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
        """Iterate over a selection (default: all records), partitioned and shuffled.

        The order is a pure function of (selection, shuffle, window, seed, epoch, rank,
        world_size, num_workers, uneven): rerunning with the same arguments yields the same
        items, on any machine and NumPy version.

        Partitioning: ``rank``/``world_size`` default to the ``RANK``/``WORLD_SIZE`` environment
        variables (else 0/1). ``num_workers`` (default 1) splits a rank's share between workers;
        ``worker`` picks one (a data loader worker process), and ``worker=None`` iterates the
        whole rank, taking items from its workers in turn as a data loader does. The PyTorch
        adapter fills them in from ``torch.distributed`` and ``get_worker_info``.

        ``shuffle="chunks"`` (default) visits the selected objects of the index's chunks (about
        64 MiB of physically adjacent objects, each read front to back) in a random order,
        dealt to workers, and mixes the objects of ``window`` consecutive chunks of a worker.
        The writer places objects randomly, so this gives near-IID items at sequential-read
        speed. ``"exact"`` is a uniform permutation of all objects at one read per object;
        ``"none"`` reads in physical order. Memory is about ``window`` chunks plus
        ``prefetch_bytes`` (about 512 MiB at the defaults; a larger ``window`` mixes more);
        objects stored in more than 64 MiB are read only when used, so memory does not grow
        with object size.

        ``prefetch_threads`` (reads in flight per worker) and ``read_size`` (most bytes per read;
        None: whole chunks or objects) tune the speed and never change the items or their order.

        ``uneven`` decides what happens when the selection doesn't divide evenly between ranks:
        ``"truncate"`` drops the excess so every rank yields the same count (safe for
        collective operations), ``"repeat"`` pads with items from the start, ``"allow"`` does
        neither.
        """
    def verify(
        self, level: Literal["quick", "structure", "full"] = "quick", *, jobs: int = 1
    ) -> VerifyReport:
        """Check the snapshot and report every problem (never raises for damage).

        ``quick``: every referenced file exists with the expected size; index files and the
        deletion list pass their checksums and structural checks; object and byte counts.
        ``structure``: also compares every shard's central directory with the index, runs
        SQLite's quick_check on catalog files, and checks that records and objects reference
        each other, and the record count. ``full``: also reads and hashes every object.
        """
    def writer(
        self,
        *,
        on_conflict: Literal["error", "replace", "skip"] = "error",
        compress: bool = False,
        compression_level: int = 3,
        frame_size: int = 2 << 20,
        shard_size: int = 2 << 30,
        chunk_size: int = 64 << 20,
        alignment: int = 4096,
        expected_bytes: int | None = None,
        max_open_shards: int = 256,
        seed: int | None = None,
        commit_every: int | None = None,
        break_stale_lock: bool = False,
        message: str = "",
    ) -> Writer:
        """Start writing a new snapshot based on this one (take the writer lock).

        ``on_conflict`` decides what ``put`` does when a key exists with *different* content
        (same content is always a no-op).

        Compression: ``compress`` is the default for ``put``: ``True`` compresses every object
        with zstd, ``False`` stores objects raw (and needs no zstd support). Raw objects allow
        zero-copy ``view`` and are extracted by every ZIP tool. Compressed objects are cut into
        independent frames of ``frame_size`` original bytes, so a byte range costs only the
        frames that overlap it; larger frames compress slightly better.

        Placement: objects are spread at random over ``ceil(expected_bytes / shard_size)`` open
        shards (16 if ``expected_bytes`` is not given; at most ``max_open_shards``), so every
        shard is a random sample of the batch. ``seed`` makes placement reproducible.
        ``alignment`` (a power of two up to 32 KiB) aligns object data in the shards;
        ``chunk_size`` is the streaming read unit recorded in the index.

        ``commit_every`` (bytes) publishes intermediate
        snapshots during a long ingest, so an interruption loses at most that much work.
        Parallel hashing and compression: ``put_many(threads=...)`` (#60).

        Raises ``LockedError`` if another writer holds the lock.
        """
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self, t: type[BaseException] | None, e: BaseException | None, tb: TracebackType | None
    ) -> None: ...

@dataclass(frozen=True, slots=True)
class RecordInfo:
    """One record, from ``Store.records``."""

    key: str
    digest: Digest
    size: int
    meta: Mapping[str, MetaValue]

@dataclass(frozen=True, slots=True)
class SnapshotInfo:
    number: int
    parent: int | None
    created: str
    objects: int
    records: int
    stored_bytes: int
    message: str

class ObjectReader(BinaryIO):
    """Seekable read-only file object over one stored object (see ``Store.open``)."""

    @property
    def digest(self) -> Digest: ...
    @property
    def size(self) -> int: ...

# ----------------------------------------------------------------------------------------------
# Writer
# ----------------------------------------------------------------------------------------------

class Writer:
    """Adds, replaces and deletes records; publishes them as one new snapshot.

    Changes are invisible to readers until ``commit``. Using the writer as a context manager
    commits on normal exit and aborts (discarding everything since the last commit) on an
    exception. There is at most one writer per store.
    """

    def put(
        self,
        source: Source,
        *,
        key: str | None = None,
        meta: Mapping[str, MetaValue] | None = None,
        compress: bool | None = None,
    ) -> Digest:
        """Store one object and its record.

        ``source`` is read once, in chunks, so objects larger than memory are fine. ``key``
        defaults to the hex digest. Content already in the store is not written again.
        ``compress`` overrides the writer's setting for this object (``None`` keeps it).
        """
    def put_many(
        self,
        items: Iterable[tuple[str | None, Source, Mapping[str, MetaValue] | None]],
        *,
        skip_existing_keys: bool = False,
        threads: int = 1,
    ) -> int:
        """``put`` each ``(key, source, meta)``.

        With ``skip_existing_keys=True`` keys already present are skipped without reading their
        source, which makes re-running an interrupted ingest cheap. Returns the number stored.
        ``threads > 1`` hashes, compresses and writes that many objects at once (at most one per
        open shard); records are still set in input order (#60).
        """
    def ingest(
        self, source: IngestSource, *, skip_existing_keys: bool = True, threads: int = 1
    ) -> int:
        """Store every object of an ingest source with its keys and metadata (#61).

        Existing keys are skipped without reading them by default, so an interrupted ingest
        (with ``commit_every``) resumes by running it again. ``threads`` as in ``put_many``; a
        tar file is read on the calling thread, its members are hashed, compressed and written
        by the threads (#67). Returns the number of records put."""
    def update_meta(self, key: str, meta: Mapping[str, MetaValue]) -> None: ...
    def add_column(self, name: str, type_: ColumnType, *, indexed: bool = False) -> None: ...
    def delete(self, key: str) -> None:
        """Remove a record. The content is removed when no other key refers to it."""
    def commit(self, message: str | None = None) -> int:
        """Publish everything written so far as a new snapshot and return its number.

        Raises ``ConcurrentCommitError`` if another writer published first (possible only if the
        lock was broken); nothing is lost from the store, but this writer's changes are not
        published.
        """
    @property
    def snapshot(self) -> int:
        """The snapshot the uncommitted changes are based on (the last one committed)."""
    def abort(self) -> None:
        """Discard everything since the last commit; the writer stays open. Needed before it can
        be used again if a write failed (for example, disk full)."""
    def close(self) -> None:
        """Discard uncommitted changes and release the lock."""
    def optimize(self, *, reshuffle: bool = False, min_dead_fraction: float = 0.10) -> int:
        """Commit, then merge all index files into one (without deleted objects) and all catalog
        files into one; rewrite shards with at least ``min_dead_fraction`` dead bytes and
        combine shards whose live data would fill less than half of ``shard_size``. Returns the
        snapshot number. Recommended after any large ingest: the result is the fastest layout
        for reading. Dead space in shards below the threshold stays until a later rewrite.

        ``reshuffle=True`` also rewrites every shard into one random layout across all batches
        (a full read and write of the data). Use it when batches differ systematically, for
        example data ingested class by class. (Reshuffling a subset is decided with
        ``Selection`` in Milestone 4.)

        Commits also merge index and catalog files automatically when several of similar size
        accumulate, so their number stays logarithmic in the store size without ``optimize``.
        """
    def repair(self) -> int:
        """Rebuild what can be derived again and commit it: damaged index files (from their
        shards' central directories), the deletion list (from the catalogs) and the manifest's
        counts. Catalog files cannot be rebuilt (keys exist only there); a damaged one makes
        ``repair`` raise ``FormatError``. Returns the snapshot number."""
    def gc(self, *, keep_snapshots: int = 2, keep_for_seconds: float = 86400.0) -> GcReport:
        """Delete snapshots beyond the retention policy and files no retained snapshot uses.

        A snapshot is kept if it is among the newest ``keep_snapshots`` *or* younger than
        ``keep_for_seconds``, so readers that opened it recently keep working.
        """
    def __enter__(self) -> Self: ...
    def __exit__(
        self, t: type[BaseException] | None, e: BaseException | None, tb: TracebackType | None
    ) -> None: ...

type MetaFn = Callable[[str], Mapping[str, MetaValue] | None]

class IngestSource:
    """Where ``Writer.ingest`` reads from. Build one with the constructors below.

    Lazy: nothing is listed or opened until ingested. ``meta_fn`` maps each key to its
    metadata (#61). A source built from an iterator of paths can be ingested once.
    """

    @classmethod
    def directory(
        cls,
        root: str | os.PathLike[str],
        *,
        pattern: str = "**/*",
        key: Literal["relative", "digest"] = "relative",
        meta_fn: MetaFn | None = None,
    ) -> Self:
        """Every regular file under ``root`` matching ``pattern`` (a glob over the POSIX
        relative path; ``**`` is any number of directories). Depth-first, each directory sorted;
        file links followed, directory links not; no ``stat`` per file. Keys are relative
        paths (or hex digests with ``key="digest"``)."""
    @classmethod
    def files(
        cls,
        paths: Iterable[str | os.PathLike[str]],
        *,
        root: str | os.PathLike[str] | None = None,
        meta_fn: MetaFn | None = None,
    ) -> Self:
        """The given files. Keys are POSIX paths relative to ``root`` (a path outside it raises
        ``ValueError``), or the paths as given."""
    @classmethod
    def tar(cls, paths: Iterable[str | os.PathLike[str]], *, meta_fn: MetaFn | None = None) -> Self:
        """Regular members of tar files (plain, gz, bz2, xz, zstd; detected from content), keyed
        by member name (``./a`` becomes ``a``; WebDataset names need nothing special). Bounded
        memory; skipped keys are seeked past in plain tars."""
    @classmethod
    def store(
        cls, store: Store, selection: Selection | None = None, *, meta_fn: MetaFn | None = None
    ) -> Self:
        """Records of another store (of the selection's objects, any snapshot), copied byte for
        byte without recompressing; content the target holds is not read. Source columns must
        exist in the target unless ``meta_fn`` drops them (returns None for them)."""

# ----------------------------------------------------------------------------------------------
# Selection
# ----------------------------------------------------------------------------------------------

class Selection:
    """A reproducible set of objects of one snapshot (``len`` counts objects).

    Select once, stream many times: a query over an unindexed column of a 10^9-record catalog
    can take minutes, so save the result with ``save`` and load it in every rank and job.
    """

    @property
    def snapshot(self) -> int: ...
    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator[Digest]:
        """The members' digests, in physical order (keys: ``store.keys(digest)``)."""
    def total_size(self) -> int: ...
    def split(
        self,
        fractions: Mapping[str, float],
        *,
        seed: int = 0,
        by: Literal["digest", "key"] | str = "digest",
    ) -> dict[str, Selection]:
        """Deterministic hash split. ``fractions`` must sum to 1.

        ``by="digest"`` (default) puts identical content in the same part, so duplicates cannot
        leak between train and test, and does not depend on the snapshot. ``by="key"`` or a
        column name (for example a group id) splits by that value instead (from each object's
        smallest matching key).
        """
    def sample(self, n: int | float, *, seed: int = 0) -> Selection:
        """A seeded random subset of ``n`` objects (an int) or of a fraction (a float); samples
        with one seed are nested."""
    def spec(self) -> SelectionSpec:
        """How the selection was made (informative)."""
    def save(self, path: str | os.PathLike[str], *, columns: Sequence[str] = ()) -> None:
        """Write the selection (its objects' rows and digests) to a file, with ``columns``
        materialized (from each object's smallest matching key) so that streams can yield them
        without catalog lookups (for example labels)."""
    @classmethod
    def load(
        cls,
        store: Store,
        path: str | os.PathLike[str],
        *,
        remap: bool = False,
        missing: Literal["error", "drop"] = "error",
    ) -> Self:
        """Load a saved selection (memory-mapped). Raises ``ValueError`` if ``store`` is another
        store, or at another snapshot than the saved one unless ``remap=True``, which maps the
        saved digests onto the store's snapshot; ``missing`` decides whether objects that
        snapshot no longer has raise or are dropped."""

class SelectionSpec(TypedDict):
    """JSON-serializable description of a selection."""

    store_id: str
    snapshot: int
    where: str | None
    params: list[MetaValue] | dict[str, MetaValue]
    keys_digest: str | None
    """SHA-256 of the explicit key list, if one was given (the list itself is not stored)."""
    steps: list[dict[str, object]]
    """The ``split``/``sample``/remap operations applied, in order."""

# ----------------------------------------------------------------------------------------------
# Streaming
# ----------------------------------------------------------------------------------------------

class Item:
    """One object yielded by a ``Stream``."""

    digest: Digest
    size: int
    columns: Mapping[str, MetaValue]
    """The selection's materialized columns (free; see ``Selection.save``)."""
    @property
    def key(self) -> str:
        """The object's smallest key (looked up in the catalog on first access)."""
    @property
    def meta(self) -> Mapping[str, MetaValue]:
        """All metadata of ``key`` (looked up in the catalog on first access)."""
    def read(self) -> bytes:
        """The object's bytes. Objects stored in up to 64 MiB come from the prefetched chunk;
        larger ones are read now."""
    def open(self) -> ObjectReader:
        """Stream the object without holding it in memory."""

class Stream(Iterable[Item]):
    """Iterator over a selection for one (rank, worker) slot. See ``Store.stream``."""

    @override
    def __iter__(self) -> Iterator[Item]: ...
    def __len__(self) -> int:
        """Items this stream (one worker, or the whole rank) yields in one epoch."""
    def state_dict(self) -> StreamState:
        """Position after the last item yielded; save it with the training checkpoint. Only
        the stream of a whole rank knows it (a single worker's stream raises ``ValueError``)."""
    def load_state_dict(self, state: StreamState) -> None:
        """Continue after the saved position; a worker's stream skips its share. The selection,
        shuffle, window, seed and ``uneven`` must match (checked). With the state's world size,
        number of workers and batch size (1 for a plain stream) the order is exactly that of an
        uninterrupted stream; with others, what is left of the epoch is shuffled and dealt again.
        All ranks may load the same state, and must after a change of setup (#114)."""
    def set_epoch(self, epoch: int) -> None:
        """From the start of `epoch`; with the epoch of a state just loaded, keeps its position."""

class StreamState(TypedDict):
    selection: SelectionSpec
    shuffle: str
    window: int
    seed: int
    epoch: int
    world_size: int
    rank: int
    num_workers: int
    uneven: str
    consumed: int
    """Items yielded by this rank (across its workers) since the last change of setup."""
    batch_size: int
    steps: int
    """Batches taken by this rank since the last change of setup."""
    earlier: list[list[int]]
    """Setups used before in this epoch: [world_size, num_workers, batch_size, steps] each."""

# ----------------------------------------------------------------------------------------------
# Reports and errors
# ----------------------------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class Problem:
    path: str
    message: str
    digest: Digest | None

@dataclass(frozen=True, slots=True)
class VerifyReport:
    level: str
    objects_checked: int
    bytes_checked: int
    problems: list[Problem]
    @property
    def ok(self) -> bool: ...

@dataclass(frozen=True, slots=True)
class GcReport:
    snapshots_removed: list[int]
    files_removed: int
    bytes_freed: int

class BlobhoardError(Exception):
    """Base class of the library's own errors."""

class FormatError(BlobhoardError):
    """A file does not conform to the format, or uses an unsupported version."""

class LockedError(BlobhoardError):
    """Another writer holds the store's lock."""

class ConcurrentCommitError(BlobhoardError):
    """Another writer published the snapshot number this writer tried to publish."""

class SnapshotExpiredError(BlobhoardError):
    """A file of the open snapshot was garbage-collected; reopen the store."""

class IntegrityError(BlobhoardError):
    """Object content does not match its digest."""
