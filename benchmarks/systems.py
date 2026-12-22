"""
The storage systems compared, behind one small interface.

Every baseline is meant to be what an experienced user of it would write: its documentation's
advice is followed, and where that leaves a choice, the options are fields that were compared by
measurement (README.md says which and why). The fields are recorded with every result.

Common ground:
    * Every read returns a complete `bytes` object, so nothing is left to be paged in later.
    * An ingest may leave data in the page cache; the caller flushes it before stopping the clock.
    * Objects have string keys. `data.key_of` makes them, in ingestion order.
    * Iteration comes in two forms: `iterate` in one process, as a plain Python loop would do it,
      and `load` through PyTorch's `DataLoader` with worker processes. `shuffle` selects the
      system's customary way of shuffling, which is not equally random in every system.
"""

from __future__ import annotations

import contextlib
import functools
import io
import itertools
import json
import multiprocessing
import os
import sqlite3
import threading
from collections import deque
from collections.abc import Callable
from collections.abc import Iterable
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO
from typing import ClassVar
from typing import Literal
from typing import Protocol
from typing import cast
from typing import override

import lmdb
import numpy as np
import torch
import wids
from torch.utils.data import DataLoader
from torch.utils.data import Dataset
from webdataset import compat
from webdataset import writer

import blobhoard
from blobhoard.torch import StreamDataset
from data import Source
from data import key_of

MiB = 1 << 20
GiB = 1 << 30
MAX_BATCH = 32
BATCH_BYTES = 64 * MiB

type Decode[T] = Callable[[bytes], T]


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

    def get(self, key: str, /) -> bytes: ...
    def read(self, key: str, offset: int, size: int, /) -> bytes: ...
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
    def reader(self, path: Path, *, random: bool = True) -> Reader: ...
    def iterate(self, stored: Stored, *, shuffle: bool, seed: int) -> Iterator[bytes]: ...
    def load[T](
        self, stored: Stored, decode: Decode[T], *, shuffle: bool, seed: int, workers: int
    ) -> Iterable[list[T]]: ...


################################################################################
# Iteration over systems with random access
################################################################################


class _KeyedDataset[T](Dataset[T]):
    """
    Map-style dataset over a `Reader`, opened by each worker for itself.
    """

    def __init__(self, open_reader: Callable[[], Reader], count: int, decode: Decode[T]) -> None:
        self._open_reader = open_reader
        self._count = count
        self._decode = decode
        self._reader: Reader | None = None

    def __len__(self) -> int:
        return self._count

    @override
    def __getitem__(self, index: int) -> T:
        if self._reader is None:
            self._reader = self._open_reader()
        return self._decode(self._reader.get(key_of(index)))


def _load_keyed[T](
    system: Files | Lmdb | Sqlite,
    stored: Stored,
    decode: Decode[T],
    *,
    shuffle: bool,
    seed: int,
    workers: int,
) -> Iterable[list[T]]:
    open_reader = functools.partial(system.reader, stored.path, random=shuffle)
    loader = DataLoader(
        _KeyedDataset(open_reader, stored.count, decode),
        batch_size=stored.batch_size,
        shuffle=shuffle,
        generator=torch.Generator().manual_seed(seed),
        num_workers=workers,
        prefetch_factor=system.prefetch_factor if workers else None,
        collate_fn=list,
    )
    return cast(Iterable[list[T]], loader)


def _iterate_keyed(
    open_reader: Callable[[], Reader], stored: Stored, *, shuffle: bool, seed: int, threads: int
) -> Iterator[bytes]:
    """
    Every object, read ahead by `threads` threads that each call `open_reader` once.
    """
    order = np.arange(stored.count)
    if shuffle:
        order = np.random.default_rng(seed).permutation(stored.count)
    positions = iter(order.tolist())
    local = threading.local()
    readers: list[Reader] = []

    def get(position: int) -> bytes:
        reader = cast(Reader | None, getattr(local, "reader", None))
        if reader is None:
            reader = local.reader = open_reader()
            readers.append(reader)
        return reader.get(key_of(position))

    with ThreadPoolExecutor(threads) as pool:
        pending = deque(pool.submit(get, p) for p in itertools.islice(positions, 2 * threads))
        while pending:
            yield pending.popleft().result()
            pending.extend(pool.submit(get, p) for p in itertools.islice(positions, 1))
    for reader in readers:
        reader.close()


################################################################################
# Loose files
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

    def close(self) -> None:
        pass


def _file_path(root: str, key: str) -> str:
    return f"{root}/{key[:-3]}/{key}.bin"


@dataclass(frozen=True)
class Files:
    """
    One file per object, 1000 to a directory, written by a pool of threads.

    Attributes:
        read_threads: Threads that read ahead when iterating in one process.
        prefetch_factor: Batches that each worker of a data loader prepares ahead; 2 is PyTorch's
            default.
    """

    name: ClassVar[str] = "files"
    parallel_ingest: ClassVar[bool] = True
    stored: ClassVar[tuple[str, ...]] = ()

    read_threads: int = 4
    prefetch_factor: int = 2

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

    def reader(self, path: Path, *, random: bool = True) -> Reader:
        return _FilesReader(path)

    def iterate(self, stored: Stored, *, shuffle: bool, seed: int) -> Iterator[bytes]:
        open_reader = functools.partial(self.reader, stored.path)
        return _iterate_keyed(
            open_reader, stored, shuffle=shuffle, seed=seed, threads=self.read_threads
        )

    def load[T](
        self, stored: Stored, decode: Decode[T], *, shuffle: bool, seed: int, workers: int
    ) -> Iterable[list[T]]:
        return _load_keyed(self, stored, decode, shuffle=shuffle, seed=seed, workers=workers)


################################################################################
# WebDataset
################################################################################


class _WidsReader:
    """
    `wids` finds objects by number. Ours are numbered by their keys, so no table is needed.
    """

    def __init__(self, path: Path, open_shards: int) -> None:
        listed = json.loads((path / "index.json").read_text())["shardlist"]
        shards = [shard | {"url": str(path / shard["url"])} for shard in listed]
        with contextlib.redirect_stderr(io.StringIO()):  # it announces every dataset
            self._dataset = wids.ShardListDataset(
                shards,
                localname=lambda name: name,  # the shards are local: read them in place
                lru_size=open_shards,
                transformations=[],
                keep=True,
            )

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
        shard_divisor: Shards are this many times smaller than asked for. A worker process reads
            whole shards, so with more of them the work is spread more evenly.
        shuffle_bytes: Expected content of the shuffle buffer of one process. The library counts
            items, so this is divided by the mean object size. The default is what blobhoard's
            default window holds.
        open_shards: Shards `wids` keeps open; its default of 10 would open one for nearly every
            random read.
        read_buffer: Bytes per read of a stream (GOPEN_BUFFER); -1 leaves it to Python.
        prefetch_factor: Batches that each worker of a data loader prepares ahead; 2 is PyTorch's
            default.
    """

    name: ClassVar[str] = "webdataset"
    parallel_ingest: ClassVar[bool] = True
    stored: ClassVar[tuple[str, ...]] = ("write_buffer", "shard_divisor")

    write_buffer: int = 1 * MiB
    shard_divisor: int = 2
    shuffle_bytes: int = 256 * MiB
    open_shards: int = 128
    read_buffer: int = -1
    prefetch_factor: int = 2

    def ingest(self, source: Source, path: Path, *, workers: int, shard_size: int) -> None:
        path.mkdir(parents=True)
        if workers == 1:
            self._write(source, path, 0, (0, len(source)), shard_size)
            self._write_index(path)
            return
        bounds = np.searchsorted(
            np.cumsum(source.objects["size"]), np.linspace(0, source.total_bytes, workers + 1)
        ).tolist()
        bounds[-1] = len(source)
        processes = [
            multiprocessing.get_context("fork").Process(
                target=self._write, args=(source, path, worker, (start, stop), shard_size)
            )
            for worker, (start, stop) in enumerate(itertools.pairwise(bounds))
        ]
        for p in processes:
            p.start()
        for p in processes:
            p.join()
        if any(p.exitcode != 0 for p in processes):
            raise RuntimeError("A WebDataset writer process failed.")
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
            maxsize=shard_size // self.shard_divisor,
            verbose=0,
            opener=opener,
            post=close,
            encoder=False,  # the values are bytes already
        ) as shards:
            for key, data in source.items(*span):
                shards.write({"__key__": key, "bin": data})
        (path / f"{worker:02d}.part").write_text(json.dumps(finished))

    def reader(self, path: Path, *, random: bool = True) -> Reader:
        return _WidsReader(path, self.open_shards)

    def _dataset(self, stored: Stored, *, shuffle: bool, seed: int) -> compat.WebDataset:
        os.environ["GOPEN_BUFFER"] = str(self.read_buffer)
        shards = sorted(str(p) for p in stored.path.glob("*.tar"))
        dataset = compat.WebDataset(
            shards, shardshuffle=len(shards) if shuffle else False, seed=seed, empty_check=False
        )
        if shuffle:
            mean = stored.total_bytes / stored.count
            items = max(2, round(self.shuffle_bytes / mean))
            return cast(compat.WebDataset, dataset.shuffle(items, seed=seed))
        return dataset

    def iterate(self, stored: Stored, *, shuffle: bool, seed: int) -> Iterator[bytes]:
        for sample in self._dataset(stored, shuffle=shuffle, seed=seed):
            yield cast(bytes, sample["bin"])

    def load[T](
        self, stored: Stored, decode: Decode[T], *, shuffle: bool, seed: int, workers: int
    ) -> Iterable[list[T]]:
        dataset = (
            self._dataset(stored, shuffle=shuffle, seed=seed)
            .map(lambda sample: decode(sample["bin"]))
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
class Lmdb:
    """
    One LMDB environment, loaded in key order without syncing until the end.

    Attributes:
        engine: The major version of LMDB: 0 (0.9, the binding's default) or 1.
        writemap: Write through a writable memory map instead of `write` calls.
        transaction_bytes: Bytes written per transaction during ingest.
        random_readahead: Keep the kernel's read-ahead on for random reads too (streams always
            have it).
        read_threads: Threads that read ahead when iterating in one process.
        prefetch_factor: Batches that each worker of a data loader prepares ahead; 2 is PyTorch's
            default.
    """

    name: ClassVar[str] = "lmdb"
    parallel_ingest: ClassVar[bool] = False
    stored: ClassVar[tuple[str, ...]] = ("engine", "writemap", "transaction_bytes")

    engine: int = 0
    writemap: bool = True
    transaction_bytes: int = 64 * MiB
    random_readahead: bool = True
    read_threads: int = 4
    prefetch_factor: int = 2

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

    def _open(self, path: Path, *, random: bool) -> lmdb.Environment:
        # NOTE: lock=False is safe because nothing writes, and needed where locks do not work.
        readahead = self.random_readahead or not random
        return lmdb.open(
            str(path), readonly=True, lock=False, readahead=readahead, max_spare_txns=8
        )

    def reader(self, path: Path, *, random: bool = True) -> Reader:
        return _LmdbReader(self._open(path, random=random))

    def iterate(self, stored: Stored, *, shuffle: bool, seed: int) -> Iterator[bytes]:
        env = self._open(stored.path, random=shuffle)  # at most one per process
        return _iterate_keyed(
            lambda: _LmdbReader(env), stored, shuffle=shuffle, seed=seed, threads=self.read_threads
        )

    def load[T](
        self, stored: Stored, decode: Decode[T], *, shuffle: bool, seed: int, workers: int
    ) -> Iterable[list[T]]:
        return _load_keyed(self, stored, decode, shuffle=shuffle, seed=seed, workers=workers)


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
class Sqlite:
    """
    One database with the objects in a blob column, loaded in one transaction.

    Attributes:
        page_size: The database page size.
        auto_vacuum: INCREMENTAL keeps a map of pages that also speeds up seeking within a blob.
        read_threads: Threads that read ahead when iterating in one process.
        prefetch_factor: Batches that each worker of a data loader prepares ahead; 2 is PyTorch's
            default.
    """

    name: ClassVar[str] = "sqlite"
    parallel_ingest: ClassVar[bool] = False
    stored: ClassVar[tuple[str, ...]] = ("page_size", "auto_vacuum")

    page_size: int = 16384
    auto_vacuum: Literal["NONE", "INCREMENTAL"] = "INCREMENTAL"
    read_threads: int = 4
    prefetch_factor: int = 2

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

    def reader(self, path: Path, *, random: bool = True) -> Reader:
        return _SqliteReader(path)

    def iterate(self, stored: Stored, *, shuffle: bool, seed: int) -> Iterator[bytes]:
        open_reader = functools.partial(self.reader, stored.path)
        return _iterate_keyed(
            open_reader, stored, shuffle=shuffle, seed=seed, threads=self.read_threads
        )

    def load[T](
        self, stored: Stored, decode: Decode[T], *, shuffle: bool, seed: int, workers: int
    ) -> Iterable[list[T]]:
        return _load_keyed(self, stored, decode, shuffle=shuffle, seed=seed, workers=workers)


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

    def reader(self, path: Path, *, random: bool = True) -> Reader:
        return blobhoard.open(path)

    def iterate(self, stored: Stored, *, shuffle: bool, seed: int) -> Iterator[bytes]:
        with blobhoard.open(stored.path) as store:
            for item in store.stream(
                shuffle=self.shuffle if shuffle else "none",
                seed=seed,
                window=self.window,
                prefetch_bytes=self.prefetch_bytes,
                prefetch_threads=self.prefetch_threads,
                read_size=self.read_size,
            ):
                yield item.read()

    def load[T](
        self, stored: Stored, decode: Decode[T], *, shuffle: bool, seed: int, workers: int
    ) -> Iterable[list[T]]:
        dataset = StreamDataset(
            blobhoard.open(stored.path),
            decode=lambda item: decode(item.read()),
            batch_size=stored.batch_size,
            num_workers=workers,
            shuffle=self.shuffle if shuffle else "none",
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
    cls.name: cls for cls in (Blobhoard, Files, WebDataset, Lmdb, Sqlite)
}
