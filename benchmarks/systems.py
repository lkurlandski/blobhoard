"""
The storage systems compared, behind one small interface.

Every baseline is meant to be what an experienced user of it would write: its documentation's
advice is followed, and where that leaves a choice, the options are fields that were compared by
measurement (README.md says which and why). The fields are recorded with every result.

Common ground:
    * Every read returns a complete copy of the object in memory, so nothing is left to be paged in
      later.
    * An ingest may leave data in the page cache; the caller flushes it before stopping the clock.
    * Objects have string keys. `data.key_of` makes them, in ingestion order.
    * `load` streams through PyTorch's `DataLoader`, always shuffled. The `shuffle` setting of a
      system says how: "exact" (any object can come next), or the system's own approximation, which
      was set to mix about as well as the others' (see `SHUFFLE_SHARDS` and `run.ENTRIES`).
"""

from __future__ import annotations

import contextlib
import functools
import importlib
import io
import itertools
import json
import mmap
import multiprocessing
import os
import pickle
import random
import sqlite3
import threading
import warnings
from collections.abc import Callable
from collections.abc import Iterable
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from typing import BinaryIO
from typing import ClassVar
from typing import Literal
from typing import Protocol
from typing import cast
from typing import override

import h5py
import lmdb
import numpy as np
import torch
import wids
from torch.utils.data import DataLoader
from torch.utils.data import Dataset
from torch.utils.data import SubsetRandomSampler
from webdataset import compat
from webdataset import writer
from wids import wids as wids_module
from wids import wids_mmtar

import blobhoard
from blobhoard.torch import StreamDataset
from data import Source
from data import key_of

MiB = 1 << 20
GiB = 1 << 30
MAX_BATCH = 32
BATCH_BYTES = 64 * MiB

SHUFFLE_SHARDS = 64
"""
What MDS's approximate shuffle draws from: with about this many shards it mixes as well as blobhoard
does with its defaults.
"""
HINT = 128 << 10
"""Bytes announced to the kernel at once: it cuts a hint off at the disk's read-ahead size."""

type Data = bytes | memoryview
type Name = int | bytes
"""What a stream calls an object: its position in the source, or its SHA-256."""
type Decode[T] = Callable[[Name, Data], T]
type Batch = Literal["loop", "threads", "hints"]


@dataclass(frozen=True)
class Stored:
    """
    A dataset stored in some system: where, and what its user knows about it.

    Attributes:
        path: Where the system keeps it.
        count: Number of objects.
        total_bytes: Their total size.
    """

    path: Path
    count: int
    total_bytes: int

    @property
    def batch_size(self) -> int:
        """
        Objects per batch of the data loaders: 32, or fewer if they are large, because a batch of
        many large objects would arrive as one lump every few seconds.
        """
        return max(1, min(MAX_BATCH, round(BATCH_BYTES * self.count / self.total_bytes)))


class Reader(Protocol):
    """
    An open store in one process and thread.
    """

    def get(self, key: str, /) -> Data: ...
    def read(self, key: str, offset: int, size: int, /) -> Data: ...
    def close(self) -> None: ...


class System(Protocol):
    """
    One storage system with its settings.

    Attributes:
        name: The name results are recorded under.
        parallel_ingest: Whether `ingest` can use more than one worker.
        stored: The settings that change what is stored, not only how it is read.
    """

    name: ClassVar[str]
    parallel_ingest: ClassVar[bool]
    stored: ClassVar[tuple[str, ...]]

    def ingest(self, source: Source, path: Path, *, workers: int, shard_size: int) -> None: ...
    def opener(self, path: Path) -> Callable[[], Reader]:
        """
        A function that opens a reader for the thread that calls it.
        """
        ...

    def load[T](
        self,
        stored: Stored,
        decode: Decode[T],
        *,
        seed: int,
        workers: int,
        positions: np.ndarray | None = None,
    ) -> Iterable[list[T]]:
        """
        A shuffled pass over all objects, or over those at `positions`.
        """
        ...


################################################################################
# Many objects at once, and loading from systems with random access
################################################################################


def many(
    open_reader: Callable[[], Reader], batch: Batch, threads: int
) -> Callable[[Sequence[str]], Iterable[Data]]:
    """
    A function that reads a batch of objects in one of three ways: one after another, with a pool of
    threads, or one after another after announcing all of them to the kernel (raw files only).
    """
    if batch == "threads":
        local = threading.local()

        def initialize() -> None:
            local.reader = open_reader()

        pool = ThreadPoolExecutor(threads, initializer=initialize)
        started = threading.Barrier(threads)
        list(pool.map(lambda _: started.wait(), range(threads)))  # every thread opens its reader
        return lambda keys: pool.map(lambda key: cast(Data, local.reader.get(key)), keys)
    reader = open_reader()
    if batch == "hints":
        return cast(_FilesReader, reader).get_announced
    return lambda keys: map(reader.get, keys)


class _KeyedDataset[T](Dataset[T]):
    """
    Map-style dataset over a `Reader`, opened by each worker for itself. The loader asks for whole
    batches (`__getitems__`).
    """

    def __init__(self, system: Keyed, stored: Stored, decode: Decode[T]) -> None:
        self._system = system
        self._stored = stored
        self._decode = decode
        self._many: Callable[[Sequence[str]], Iterable[Data]] | None = None

    def __len__(self) -> int:
        return self._stored.count

    @override
    def __getitem__(self, index: int) -> T:
        return self.__getitems__([index])[0]

    def __getitems__(self, indices: list[int]) -> list[T]:
        if self._many is None:
            system = self._system
            self._many = many(system.opener(self._stored.path), system.batch, system.threads)
        found = self._many([key_of(i) for i in indices])
        return [self._decode(i, data) for i, data in zip(indices, found, strict=True)]


@dataclass(frozen=True)
class Keyed:
    """
    A system whose streams are random reads: PyTorch's sampler draws a new order of the keys.

    Attributes:
        batch: How a worker reads the objects of a batch (see `many`).
        threads: Threads per worker, for `batch="threads"`.
        prefetch_factor: Batches that each worker of a data loader prepares ahead; 2 is PyTorch's
            default.
    """

    batch: Batch = "loop"
    threads: int = 8
    prefetch_factor: int = 2

    def opener(self, path: Path) -> Callable[[], Reader]:
        raise NotImplementedError

    def load[T](
        self,
        stored: Stored,
        decode: Decode[T],
        *,
        seed: int,
        workers: int,
        positions: np.ndarray | None = None,
    ) -> Iterable[list[T]]:
        chosen = range(stored.count) if positions is None else positions.tolist()
        loader = DataLoader(
            _KeyedDataset(self, stored, decode),
            batch_size=stored.batch_size,
            sampler=SubsetRandomSampler(chosen, generator=torch.Generator().manual_seed(seed)),
            num_workers=workers,
            prefetch_factor=self.prefetch_factor if workers else None,
            collate_fn=list,
        )
        return cast(Iterable[list[T]], loader)


################################################################################
# Raw files
################################################################################


class _FilesReader:
    def __init__(self, root: Path) -> None:
        self._root = str(root)

    def get(self, key: str) -> bytes:
        with open(_file_path(self._root, key), "rb", buffering=0) as f:
            return cast(bytes, f.read())

    def read(self, key: str, offset: int, size: int) -> bytes:
        fd = os.open(_file_path(self._root, key), os.O_RDONLY)
        try:
            return os.pread(fd, size, offset)
        finally:
            os.close(fd)

    def get_announced(self, keys: Sequence[str]) -> Iterable[bytes]:
        files = [open(_file_path(self._root, key), "rb", buffering=0) for key in keys]  # noqa: SIM115 - closed below, after all were announced
        for file in files:
            for offset in range(0, os.fstat(file.fileno()).st_size, HINT):
                os.posix_fadvise(file.fileno(), offset, HINT, os.POSIX_FADV_WILLNEED)
        for file in files:
            with file:
                yield cast(bytes, file.read())

    def close(self) -> None:
        pass


def _file_path(root: str, key: str) -> str:
    return f"{root}/{key[:-3]}/{key}.bin"


@dataclass(frozen=True)
class Files(Keyed):
    """
    One file per object, 1000 to a directory, written by a pool of threads.
    """

    name: ClassVar[str] = "files"
    parallel_ingest: ClassVar[bool] = True
    stored: ClassVar[tuple[str, ...]] = ()

    def ingest(self, source: Source, path: Path, *, workers: int, shard_size: int) -> None:
        for first in range(0, len(source), 1000):
            Path(_file_path(str(path), key_of(first))).parent.mkdir(parents=True)

        def write(start: int) -> None:
            for key, data in source.items(start, min(start + 64, len(source))):
                with open(_file_path(str(path), key), "xb", buffering=0) as f:
                    written = f.write(data)
                if written != len(data):
                    raise OSError(f"Wrote {written} of {len(data)} bytes of {key}.")

        with ThreadPoolExecutor(workers) as pool:
            for _ in pool.map(write, range(0, len(source), 64)):
                pass

    @override
    def opener(self, path: Path) -> Callable[[], Reader]:
        return functools.partial(_FilesReader, path)


################################################################################
# WebDataset
################################################################################


def in_processes(
    source: Source, workers: int, write: Callable[[int, tuple[int, int]], None]
) -> None:
    """
    Call `write(worker, (start, stop))` in one process per worker, each for as many bytes.
    """
    bounds = np.searchsorted(
        np.cumsum(source.objects["size"]), np.linspace(0, source.total_bytes, workers + 1)
    ).tolist()
    bounds[-1] = len(source)
    context = multiprocessing.get_context("fork")
    processes = [
        context.Process(target=write, args=(worker, span))
        for worker, span in enumerate(itertools.pairwise(bounds))
    ]
    for p in processes:
        p.start()
    for p in processes:
        p.join()
    if any(p.exitcode != 0 for p in processes):
        raise RuntimeError("A writer process failed.")


INDEX = "wids-index.pickle"


def index_tar_shards(path: Path) -> None:
    """
    Scan the shards once and save where their objects are. `wids` keeps no index and would
    scan each shard again in every process that opens it.
    """
    shards = {}
    for file in sorted(path.glob("*.tar")):
        with file.open("rb") as stream:
            shard = wids_module.IndexedTarSamples(path=str(file), stream=stream)
            reader = cast(wids_mmtar.MMIndexedTar, shard.reader)
            shards[file.name] = reader.by_name, reader.by_index, shard.samples
            shard.close()
    (path / INDEX).write_bytes(pickle.dumps(shards))


def _open_indexed(file: Path, index: tuple[Any, Any, Any]) -> object:
    """
    What `wids` keeps of an open shard, made from the saved index instead of a scan.
    """
    reader = wids_mmtar.MMIndexedTar.__new__(wids_mmtar.MMIndexedTar)
    reader.cleanup_callback = None
    reader.stream = file.open("rb")
    reader.mmapped_file = mmap.mmap(reader.stream.fileno(), 0, access=mmap.ACCESS_READ)
    reader.by_name, reader.by_index, samples = index
    shard = wids_module.IndexedTarSamples.__new__(wids_module.IndexedTarSamples)
    shard.path, shard.stream = str(file), reader.stream
    shard.reader, shard.samples = reader, samples
    return shard


class _WidsReader:
    """
    `wids` finds objects by number. Ours are numbered by their keys, so no table is needed. Every
    shard is opened at once and stays open.
    """

    def __init__(self, path: Path) -> None:
        listed = json.loads((path / "index.json").read_text())["shardlist"]
        shards = [shard | {"url": str(path / shard["url"])} for shard in listed]
        # It announces every dataset, and warns that many open shards need many file descriptors.
        with contextlib.redirect_stderr(io.StringIO()), warnings.catch_warnings():
            warnings.simplefilter("ignore")
            self._dataset = wids.ShardListDataset(
                shards,
                localname=lambda name: name,  # the shards are local: read them in place
                lru_size=len(shards) + 1,
                transformations=[],
                keep=True,
            )
        saved = pickle.loads((path / INDEX).read_bytes())  # noqa: S301 - written by `index_tar_shards`
        for name, index in saved.items():
            self._dataset.cache.lru[str(path / name)] = _open_indexed(path / name, index)

    def get(self, key: str) -> bytes:
        return cast(bytes, self._dataset[int(key)][".bin"].getvalue())

    def read(self, key: str, offset: int, size: int) -> bytes:
        # NOTE: there are no partial reads; the library copies the whole object.
        with cast(io.BytesIO, self._dataset[int(key)][".bin"]).getbuffer() as view:
            return bytes(view[offset : offset + size])

    def close(self) -> None:
        self._dataset.close()


@dataclass(frozen=True)
class WebDataset:
    """
    Uncompressed tar shards. Parallel ingest gives each process its own shards.

    Streams read shards from start to end. Shuffling is the library's usual combination: shards in
    random order, then a buffer that items are drawn from at random. Random reads use `wids`, the
    companion package for that.

    Attributes:
        write_buffer: Buffer size of each shard file being written.
        shard_bytes: Size of a shard, but at most half of what is asked for. A worker process reads
            whole shards, so with more of them the work is spread more evenly.
        shuffle_bytes: Expected content of the shuffle buffer of one process. The library counts
            items, so this is divided by the mean object size.
        read_buffer: Bytes per read of a stream (GOPEN_BUFFER); -1 leaves it to Python.
        prefetch_factor: Batches that each worker of a data loader prepares ahead; 2 is PyTorch's
            default.
    """

    name: ClassVar[str] = "webdataset"
    parallel_ingest: ClassVar[bool] = True
    stored: ClassVar[tuple[str, ...]] = ("write_buffer", "shard_bytes")

    write_buffer: int = 1 * MiB
    shard_bytes: int = 1 * GiB
    shuffle_bytes: int = 256 * MiB
    read_buffer: int = -1
    prefetch_factor: int = 2

    def ingest(self, source: Source, path: Path, *, workers: int, shard_size: int) -> None:
        path.mkdir(parents=True)
        in_processes(
            source,
            workers,
            lambda worker, span: self._write(source, path, worker, span, shard_size),
        )
        self._write_index(path)

    def _write_index(self, path: Path) -> None:
        """
        Join the writers' shard lists into the description that `wids` opens.
        """
        parts = sorted(path.glob("*.part"))
        shards = [shard for part in parts for shard in json.loads(part.read_text())]
        for part in parts:
            part.unlink()
        (path / "index.json").write_text(json.dumps({"wids_version": 1, "shardlist": shards}))

    def _write(
        self, source: Source, path: Path, worker: int, span: tuple[int, int], shard_size: int
    ) -> None:
        shard: list[BinaryIO] = []
        finished: list[dict[str, str | int]] = []

        def opener(name: str) -> BinaryIO:
            file = open(name, "wb", buffering=self.write_buffer)  # noqa: SIM115 - closed by `post`
            shard.append(file)
            return shard[-1]

        def close(name: str) -> None:
            shard.pop().close()  # the library closes only files it opened
            finished.append({"url": Path(name).name, "nsamples": shards.count})

        with writer.ShardWriter(
            f"{path}/{worker:02d}-%06d.tar",
            maxcount=len(source),
            maxsize=min(self.shard_bytes, shard_size // 2),
            verbose=0,
            opener=opener,
            post=close,
            encoder=False,  # the values are bytes already
        ) as shards:
            for key, data in source.items(*span):
                shards.write({"__key__": key, "bin": data})
        (path / f"{worker:02d}.part").write_text(json.dumps(finished))

    def opener(self, path: Path) -> Callable[[], Reader]:
        return functools.partial(_WidsReader, path)

    def load[T](
        self,
        stored: Stored,
        decode: Decode[T],
        *,
        seed: int,
        workers: int,
        positions: np.ndarray | None = None,
    ) -> Iterable[list[T]]:
        os.environ["GOPEN_BUFFER"] = str(self.read_buffer)
        shards = sorted(str(p) for p in stored.path.glob("*.tar"))
        # Not with `shardshuffle`: it comes after the shards were dealt to the workers, and starts
        # as soon as it holds 100, so the first ones would come first.
        random.Random(seed).shuffle(shards)
        dataset = compat.WebDataset(shards, shardshuffle=False, seed=seed, empty_check=False)
        if positions is not None:
            chosen = frozenset(positions.tolist())
            dataset = dataset.select(lambda sample: int(sample["__key__"]) in chosen)
        items = max(2, round(self.shuffle_bytes * stored.count / stored.total_bytes))
        dataset = (
            dataset.shuffle(items, seed=seed)
            .map(lambda sample: decode(int(sample["__key__"]), sample["bin"]))
            .batched(stored.batch_size, collation_fn=None)
        )
        loader = compat.WebLoader(
            dataset,
            batch_size=None,
            num_workers=workers,
            prefetch_factor=self.prefetch_factor if workers else None,
        )
        return cast(Iterable[list[T]], loader)


################################################################################
# LMDB
################################################################################


class _LmdbReader:
    """
    Transactions of one thread. Closing the reader closes the environment.
    """

    def __init__(self, env: lmdb.Environment) -> None:
        self._env = env
        self._txn = env.begin()
        self._view = env.begin(buffers=True)

    def get(self, key: str) -> bytes:
        value = self._txn.get(key.encode())
        if not isinstance(value, bytes):
            raise KeyError(key)
        return value

    def read(self, key: str, offset: int, size: int) -> bytes:
        # NOTE: the binding touches every page of a value before it returns even a view of it, so
        # a short range of a large value costs as much I/O as the whole value.
        value = self._view.get(key.encode())
        if value is None:
            raise KeyError(key)
        return bytes(value[offset : offset + size])

    def close(self) -> None:
        self._txn.abort()
        self._view.abort()
        self._env.close()


@dataclass(frozen=True)
class Lmdb(Keyed):
    """
    One LMDB environment, loaded in key order without syncing until the end.

    Attributes:
        engine: The major version of LMDB: 0 (0.9, the binding's default) or 1.
        writemap: Write through a writable memory map instead of `write` calls.
        transaction_bytes: Bytes written per transaction during ingest.
        readahead: Keep the kernel's read-ahead on.
    """

    name: ClassVar[str] = "lmdb"
    parallel_ingest: ClassVar[bool] = False
    stored: ClassVar[tuple[str, ...]] = ("engine", "writemap", "transaction_bytes")

    engine: int = 0
    writemap: bool = True
    transaction_bytes: int = 64 * MiB
    readahead: bool = True

    def ingest(self, source: Source, path: Path, *, workers: int, shard_size: int) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with lmdb.open(
            str(path),
            map_size=GiB,
            sync=False,
            meminit=False,
            writemap=self.writemap,
            lib_version=self.engine,
        ) as env:
            # A large value takes whole pages of its own after a page header of at most 24 bytes,
            # and a small one at most one page; the B-tree adds little more. The page is LMDB's own
            # (the OS page, capped by the engine), so pages of 32 or 64 KiB waste far more per
            # object than 4 KiB ones. The map is sized to this bound and no larger: file systems
            # that do not track sparse files (CephFS) report the whole map as allocated.
            page = env.stat()["psize"]
            pages = int(((source.objects["size"] + 24 + page - 1) // page).sum())
            env.set_mapsize(pages * page + 64 * len(source) + GiB)
            items = source.items()
            item = next(items, None)
            while item is not None:
                with env.begin(write=True) as txn:
                    pending = 0
                    while item is not None and pending < self.transaction_bytes:
                        key, data = item
                        txn.put(key.encode(), data, append=True)
                        pending += len(data)
                        item = next(items, None)
            env.sync(True)

    @override
    def opener(self, path: Path) -> Callable[[], Reader]:
        # A process may open an environment only once, so its threads share it.
        # NOTE: lock=False is safe because nothing writes, and needed where locks do not work.
        env = lmdb.open(
            str(path), readonly=True, lock=False, readahead=self.readahead, max_spare_txns=64
        )
        return functools.partial(_LmdbReader, env)


################################################################################
# SQLite
################################################################################


class _SqliteReader:
    def __init__(self, path: Path) -> None:
        # immutable=1 skips locking and change detection, as a read-only dataset allows.
        # Only the thread that uses a reader opens it, but another one may close it.
        self._db = sqlite3.connect(
            f"file:{path}?mode=ro&immutable=1", uri=True, check_same_thread=False
        )
        self._db.execute("PRAGMA cache_size = -65536")

    def get(self, key: str) -> bytes:
        (data,) = self._db.execute("SELECT data FROM objects WHERE key = ?", (key,)).fetchone()
        return cast(bytes, data)

    def read(self, key: str, offset: int, size: int) -> bytes:
        (row,) = self._db.execute("SELECT id FROM objects WHERE key = ?", (key,)).fetchone()
        with self._db.blobopen("objects", "data", row, readonly=True) as blob:
            blob.seek(offset)
            return blob.read(size)

    def close(self) -> None:
        self._db.close()


@dataclass(frozen=True)
class Sqlite(Keyed):
    """
    One database with the objects in a blob column, loaded in one transaction.

    Attributes:
        page_size: The database page size.
        auto_vacuum: INCREMENTAL keeps a map of pages that also speeds up seeking within a blob.
    """

    name: ClassVar[str] = "sqlite"
    parallel_ingest: ClassVar[bool] = False
    stored: ClassVar[tuple[str, ...]] = ("page_size", "auto_vacuum")

    page_size: int = 16384
    auto_vacuum: Literal["NONE", "INCREMENTAL"] = "INCREMENTAL"

    def ingest(self, source: Source, path: Path, *, workers: int, shard_size: int) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(path, isolation_level=None)
        # A new database needs no journal: after a crash it would be loaded again.
        for pragma in (
            f"page_size = {self.page_size}",
            f"auto_vacuum = {self.auto_vacuum}",
            "journal_mode = OFF",
            "synchronous = OFF",
            "locking_mode = EXCLUSIVE",
            "cache_size = -262144",
        ):
            db.execute(f"PRAGMA {pragma}")
        db.execute("BEGIN")
        db.execute("CREATE TABLE objects(id INTEGER PRIMARY KEY, key TEXT NOT NULL, data BLOB)")
        db.executemany("INSERT INTO objects(key, data) VALUES (?, ?)", source.items())
        db.execute("CREATE UNIQUE INDEX objects_key ON objects(key)")
        db.execute("COMMIT")
        db.close()

    @override
    def opener(self, path: Path) -> Callable[[], Reader]:
        return functools.partial(_SqliteReader, path)


################################################################################
# HDF5
################################################################################


class _Hdf5Reader:
    def __init__(self, path: Path) -> None:
        self._file: Any = h5py.File(path, "r", locking=False)
        self._ends = self._file["ends"][:] if "ends" in self._file else None
        self._data: Any = self._file["data"] if "ends" in self._file else None

    def get(self, key: str) -> memoryview:
        if self._ends is None:
            return self._copy(self._file[f"{key[:-3]}/{key}"], 0, None)
        position = int(key)
        start = int(self._ends[position - 1]) if position else 0
        return self._copy(self._data, start, int(self._ends[position]))

    def read(self, key: str, offset: int, size: int) -> memoryview:
        if self._ends is None:
            found = self._file[f"{key[:-3]}/{key}"]
            return self._copy(found, offset, min(offset + size, len(found)))
        position = int(key)
        start = (int(self._ends[position - 1]) if position else 0) + offset
        return self._copy(self._data, start, min(start + size, int(self._ends[position])))

    @staticmethod
    def _copy(data: h5py.Dataset, start: int, stop: int | None) -> memoryview:
        return memoryview(data[start:stop])

    def close(self) -> None:
        self._file.close()


@dataclass(frozen=True)
class Hdf5(Keyed):
    """
    One HDF5 file, uncompressed and contiguous. `h5py` runs one call at a time in a process, so
    threads would not help.

    Attributes:
        layout: "array" puts all objects into one byte array, with a second array of where each
            ends; "objects" makes a dataset for each, 1000 to a group.
    """

    name: ClassVar[str] = "hdf5"
    parallel_ingest: ClassVar[bool] = False
    stored: ClassVar[tuple[str, ...]] = ("layout",)

    layout: Literal["array", "objects"] = "array"

    def ingest(self, source: Source, path: Path, *, workers: int, shard_size: int) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with h5py.File(path, "w", libver="latest") as file:
            if self.layout == "objects":
                for key, data in source.items():
                    file.create_dataset(f"{key[:-3]}/{key}", data=np.frombuffer(data, np.uint8))
                return
            ends = np.cumsum(source.objects["size"])
            file.create_dataset("ends", data=ends)
            array = file.create_dataset("data", (source.total_bytes,), np.uint8)
            start = 0
            for (_, data), end in zip(source.items(), ends.tolist(), strict=True):
                array[start:end] = np.frombuffer(data, np.uint8)
                start = end

    @override
    def opener(self, path: Path) -> Callable[[], Reader]:
        return functools.partial(_Hdf5Reader, path)


################################################################################
# MosaicML Streaming
################################################################################


def _streaming() -> Any:
    """
    The package. It needs an older NumPy than the others get, so it has an environment of its own
    and is imported only where it is used.
    """
    return importlib.import_module("streaming")


class _MdsReader:
    def __init__(self, path: Path) -> None:
        self._dataset = _streaming().LocalDataset(str(path))

    def get(self, key: str) -> bytes:
        return cast(bytes, self._dataset[int(key)]["data"])

    def read(self, key: str, offset: int, size: int) -> bytes:
        # NOTE: there are no partial reads; the library copies the whole object.
        return self.get(key)[offset : offset + size]

    def close(self) -> None:
        pass


def _write_mds(source: Source, path: Path, span: tuple[int, int], shard_size: int) -> None:
    columns = {"key": "str", "data": "bytes"}
    with _streaming().MDSWriter(out=str(path), columns=columns, size_limit=shard_size) as writer:
        for key, data in source.items(*span):
            writer.write({"key": key, "data": bytes(data)})


@dataclass(frozen=True)
class Mds(Keyed):
    """
    MosaicML Streaming's shards, stored and read locally. Parallel ingest gives each process its own
    shards. A part of the objects is streamed with random reads, for which the package has a dataset
    class; its streaming dataset only takes whole shards.

    Attributes:
        shard_bytes: Size of a shard, or of the largest object if that is more. 64 MiB is the
            package's default; 1 GiB was not faster.
        shuffle: "window" is the package's default algorithm with a block of SHUFFLE_SHARDS shards,
            "exact" its global shuffle.
    """

    name: ClassVar[str] = "mds"
    parallel_ingest: ClassVar[bool] = True
    stored: ClassVar[tuple[str, ...]] = ("shard_bytes",)

    shard_bytes: int = 64 * MiB
    shuffle: Literal["window", "exact"] = "window"

    def ingest(self, source: Source, path: Path, *, workers: int, shard_size: int) -> None:
        # An object that does not fit into a shard makes the library write an empty one before it.
        largest = int(source.objects["size"].max()) + MiB
        limit = max(min(self.shard_bytes, shard_size), largest)
        in_processes(
            source,
            workers,
            lambda worker, span: _write_mds(source, path / f"{worker:02d}", span, limit),
        )
        _streaming().base.util.merge_index(str(path), keep_local=True)

    @override
    def opener(self, path: Path) -> Callable[[], Reader]:
        return functools.partial(_MdsReader, path)

    @override
    def load[T](
        self,
        stored: Stored,
        decode: Decode[T],
        *,
        seed: int,
        workers: int,
        positions: np.ndarray | None = None,
    ) -> Iterable[list[T]]:
        if positions is not None:
            return super().load(stored, decode, seed=seed, workers=workers, positions=positions)
        streaming = _streaming()
        streaming.base.util.clean_stale_shared_memory()  # what an interrupted run left behind
        shards = len(json.loads((stored.path / "index.json").read_text())["shards"])
        window = SHUFFLE_SHARDS * stored.count / shards
        dataset = streaming.StreamingDataset(
            local=str(stored.path),
            batch_size=stored.batch_size,
            shuffle=True,
            shuffle_seed=seed,
            shuffle_algo="naive" if self.shuffle == "exact" else "py1e",
            shuffle_block_size=max(2, round(window)),
            num_canonical_nodes=1,
        )

        def collate(samples: list[dict[str, Any]]) -> list[T]:
            return [decode(int(sample["key"]), sample["data"]) for sample in samples]

        loader = DataLoader(
            dataset,
            batch_size=stored.batch_size,
            num_workers=workers,
            prefetch_factor=self.prefetch_factor if workers else None,
            collate_fn=collate,
        )
        return cast(Iterable[list[T]], loader)


################################################################################
# blobhoard
################################################################################


@dataclass(frozen=True)
class Blobhoard:
    """
    The library itself, with its defaults.

    Attributes:
        chunk_size, alignment, compress, frame_size: As in `Store.writer`.
        commits: Batches the dataset is ingested in, each published on its own.
        optimize: Whether to end the ingest with `Writer.optimize`.
        shuffle, window, prefetch_bytes, prefetch_threads, read_size: As in `Store.stream`.
    """

    name: ClassVar[str] = "blobhoard"
    parallel_ingest: ClassVar[bool] = True
    stored: ClassVar[tuple[str, ...]] = (
        "chunk_size",
        "alignment",
        "compress",
        "frame_size",
        "commits",
        "optimize",
    )

    chunk_size: int = 64 * MiB
    alignment: int = 4096
    compress: bool = False
    frame_size: int = 2 * MiB
    commits: int = 1
    optimize: bool = False
    shuffle: Literal["chunks", "exact"] = "chunks"
    window: int = 4
    prefetch_bytes: int = 256 * MiB
    prefetch_threads: int = 4
    read_size: int | None = None

    def ingest(self, source: Source, path: Path, *, workers: int, shard_size: int) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with (
            blobhoard.create(path) as store,
            store.writer(
                compress=self.compress,
                frame_size=self.frame_size,
                shard_size=shard_size,
                chunk_size=self.chunk_size,
                alignment=self.alignment,
                expected_bytes=source.total_bytes,
                seed=0,
            ) as writer,
        ):
            bounds = np.linspace(0, len(source), self.commits + 1).astype(int).tolist()
            for start, stop in itertools.pairwise(bounds):
                items = ((key, data, None) for key, data in source.items(start, stop))
                writer.put_many(items, threads=workers)
                writer.commit()
            if self.optimize:
                writer.optimize()

    def opener(self, path: Path) -> Callable[[], Reader]:
        return functools.partial(blobhoard.open, path)

    def load[T](
        self,
        stored: Stored,
        decode: Decode[T],
        *,
        seed: int,
        workers: int,
        positions: np.ndarray | None = None,
    ) -> Iterable[list[T]]:
        store = blobhoard.open(stored.path)
        selection = None
        if positions is not None:
            selection = store.select(keys=map(key_of, positions.tolist()))
        dataset = StreamDataset(
            store,
            selection,
            # The key would need a lookup in the catalog, the digest is at hand.
            decode=lambda item: decode(bytes(item.digest), item.read()),
            batch_size=stored.batch_size,
            num_workers=workers,
            shuffle=self.shuffle,
            seed=seed,
            window=self.window,
            prefetch_bytes=self.prefetch_bytes,
            prefetch_threads=self.prefetch_threads,
            read_size=self.read_size,
        )
        loader = DataLoader(
            dataset, batch_size=stored.batch_size, num_workers=workers, collate_fn=list
        )
        return cast(Iterable[list[T]], loader)


SYSTEMS: dict[str, type[System]] = {
    cls.name: cls for cls in (Blobhoard, Files, WebDataset, Lmdb, Sqlite, Hdf5, Mds)
}
