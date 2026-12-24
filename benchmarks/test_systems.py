"""Every system must return exactly the bytes that were stored, in every way they can be read."""

import gc
import hashlib
import importlib.util
import threading
import time
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import cast

import numpy as np
import pytest

import blobhoard
import synthetic_store
from data import Source
from data import key_of
from data import prepare_spec
from synthetic import DatasetSpec
from synthetic import KiB
from synthetic import LogNormal
from systems import SYSTEMS
from systems import Batch
from systems import Blobhoard
from systems import Data
from systems import Files
from systems import Hdf5
from systems import Lmdb
from systems import Mds
from systems import Name
from systems import Sqlite
from systems import Stored
from systems import System
from systems import WebDataset
from systems import index_tar_shards
from systems import many

HAS_MDS = importlib.util.find_spec("streaming") is not None  # it has an environment of its own

VARIANTS: list[System] = [
    *(cls() for name, cls in SYSTEMS.items() if name != "mds" or HAS_MDS),
    Files(batch="threads"),
    Files(batch="hints"),
    Lmdb(engine=1, writemap=False, transaction_bytes=1 << 20, readahead=False, batch="threads"),
    Sqlite(page_size=65536, auto_vacuum="NONE", batch="threads"),
    Hdf5(layout="objects"),
    Blobhoard(compress=True, shuffle="exact", alignment=1),
    Blobhoard(commits=3, optimize=True),
    WebDataset(write_buffer=8192, shuffle_bytes=1 << 20, read_buffer=1 << 20),
    *([Mds(shard_bytes=1 << 18, shuffle="exact")] if HAS_MDS else []),
]
ids = [str(v) for v in VARIANTS]


@pytest.fixture(autouse=True)
def _threads_end() -> Iterator[None]:
    """
    Wait for the threads of a test's readers to end. They keep an LMDB environment open, and then
    the next test could not open it in a forked process.
    """
    before = threading.active_count()
    yield
    gc.collect()
    deadline = time.monotonic() + 10
    while threading.active_count() > before and time.monotonic() < deadline:
        time.sleep(0.01)
    time.sleep(0.05)  # a thread frees what it holds just after it stops counting


@pytest.fixture(scope="session")
def source(tmp_path_factory: pytest.TempPathFactory) -> Source:
    sizes = LogNormal(median=40 * KiB, sigma=1.5, minimum=1, maximum=1 << 20)
    return prepare_spec("test", DatasetSpec(300, sizes), tmp_path_factory.mktemp("source"))


@pytest.fixture(scope="session", params=VARIANTS, ids=ids)
def stored(
    request: pytest.FixtureRequest, source: Source, tmp_path_factory: pytest.TempPathFactory
) -> tuple[System, Stored]:
    system = cast(System, request.param)
    path = tmp_path_factory.mktemp("stores") / "store"
    workers = 4 if system.parallel_ingest else 1
    system.ingest(source, path, workers=workers, shard_size=1 << 20)
    if system.name == "webdataset":
        index_tar_shards(path)
    return system, Stored(path, len(source), source.total_bytes)


def test_source_matches_its_digests(source: Source) -> None:
    assert [hashlib.sha256(d).digest() for _, d in source.items()] == source.digests()


def test_random_reads(source: Source, stored: tuple[System, Stored]) -> None:
    system, store = stored
    reader = system.opener(store.path)()
    for position in range(0, len(source), 7):
        expected = bytes(source.data(position))
        assert reader.get(key_of(position)) == expected
        offset = len(expected) // 3
        assert reader.read(key_of(position), offset, 4096) == expected[offset : offset + 4096]
    reader.close()


@pytest.mark.parametrize("batch", ["loop", "threads", "hints"])
def test_batches(source: Source, stored: tuple[System, Stored], batch: Batch) -> None:
    system, store = stored
    if (batch == "hints" and system.name != "files") or system.name == "webdataset":
        pytest.skip("Not a way to read from this system.")
    read = many(system.opener(store.path), batch, 3)
    positions = [5, 3, 250, 3]
    found = [bytes(data) for data in read([key_of(p) for p in positions])]
    assert found == [bytes(source.data(p)) for p in positions]


def _digest(name: Name, data: Data) -> tuple[Name, bytes]:
    return name, hashlib.sha256(data).digest()


# The main thread of a test process may have helpers running when the loader forks; the
# benchmarks start every measurement in a fresh process.
@pytest.mark.filterwarnings("ignore:.*use of fork:DeprecationWarning")
@pytest.mark.parametrize("part", [False, True])
@pytest.mark.parametrize("workers", [3, 0])  # in this order: LMDB cannot be open at a fork
def test_loading_yields_every_object_once_and_names_it(
    source: Source, stored: tuple[System, Stored], part: bool, workers: int
) -> None:
    system, store = stored
    positions = np.arange(10, 200, 3) if part else None
    loader = system.load(store, _digest, seed=3, workers=workers, positions=positions)
    found = [pair for batch in loader for pair in batch]
    digests = source.digests()
    expected = digests if positions is None else [digests[p] for p in positions]
    assert Counter(digest for _, digest in found) == Counter(expected)
    assert [digest for _, digest in found] != expected
    assert all(
        digest == (name if isinstance(name, bytes) else digests[name]) for name, digest in found
    )


def test_tar_shards_come_in_random_order(source: Source, tmp_path: Path) -> None:
    system = WebDataset(shard_bytes=1, shuffle_bytes=1)
    system.ingest(source, tmp_path / "store", workers=1, shard_size=1 << 20)
    stored = Stored(tmp_path / "store", len(source), source.total_bytes)
    assert len(list(stored.path.glob("*.tar"))) == len(source)
    names = [name for batch in system.load(stored, _digest, seed=1, workers=0) for name, _ in batch]
    first = np.array(names[: len(names) // 8], dtype=np.int64)
    assert abs(first.mean() / len(source) - 0.5) < 0.15


@pytest.mark.parametrize("objects", [1000, 50_000])
def test_synthetic_store_is_valid(tmp_path: Path, objects: int) -> None:
    synthetic_store.make(tmp_path / "store", objects)
    with blobhoard.open(tmp_path / "store") as store:
        assert len(store) == objects
        for position in (0, objects // 2, objects - 1):
            assert store.get(synthetic_store.key(position)) == bytes(synthetic_store.OBJECT_SIZE)
